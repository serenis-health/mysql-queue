import { CallbackContext, Job, JobProcessingResult, JobWithQueueName, Queue, Session, WorkerCallback } from "./types";
import { executeJobsConcurrently, JobExecutionResult } from "./concurrentJobProcessor";
import { Database } from "./database";
import { errorToJson } from "./utils";
import { Logger } from "./logger";
import { PoolConnection } from "mysql2/promise";

export function JobProcessor(
  database: Database,
  logger: Logger,
  queue: Queue,
  callback: WorkerCallback,
  workerAbortSignal: AbortSignal,
  options: JobProcessorOptions,
) {
  let pausedCacheExpiresAt = 0;

  return {
    async process(): Promise<boolean> {
      if (workerAbortSignal.aborted) return false;
      if (await isQueuePaused()) return false;
      const start = Date.now();

      const jobs = await claimJobsForProcessing();
      if (!jobs) return false;

      await Promise.all(
        jobs.map(async (job) => {
          try {
            await options.onJobClaimed?.({ ...job, queueName: queue.name });
          } catch (error) {
            logger.error({ error: errorToJson(error as Error), jobId: job.id }, `jobProcessor.onJobClaimed.error`);
          }
        }),
      );

      const result = await executeJobsConcurrently(jobs, options.callbackBatchSize, workerAbortSignal, executeCallbackWithTimeout);

      await persistResults(result.successful.ids, result.failed);

      logger.debug({ elapsedSeconds: (Date.now() - start) / 1000, jobCount: jobs.length }, `jobProcessor.processed`);

      await Promise.all(
        jobs.map(async (job) => {
          try {
            await options.onJobProcessed?.({ ...job, queueName: queue.name }, processingResultOf(result, job));
          } catch (error) {
            logger.error({ error: errorToJson(error as Error), jobId: job.id }, `jobProcessor.onJobProcessed.error`);
          }
        }),
      );

      return true;
    },
  };

  async function isQueuePaused(): Promise<boolean> {
    if (Date.now() < pausedCacheExpiresAt) return false;
    const paused = await database.isQueuePaused(queue.id);
    pausedCacheExpiresAt = paused ? 0 : Date.now() + PAUSED_CACHE_TTL_MS;
    return paused;
  }

  async function claimJobsForProcessing() {
    return await database.runWithPoolConnection(async (connection) => {
      return await database.runTransaction(async (trx) => {
        const jobs = (await database.getPendingJobs(trx, queue.id, options.pollingBatchSize)) as Job[];
        if (jobs.length === 0) return;

        const jobIds = jobs.map((job) => job.id);
        await database.markJobsAsRunning(trx, jobIds);
        logger.debug({ jobIds }, `jobProcessor.jobsClaimed`);
        return jobs;
      }, connection);
    });
  }

  async function executeCallbackWithTimeout(
    jobs: Job[],
    jobIds: string[],
    callbackAbortController: AbortController,
  ): Promise<{ shouldMarkAsCompleted: boolean }> {
    let shouldMarkAsCompleted = true;
    const context = createCallbackContext();

    const callbackPromise = callback(jobs, callbackAbortController.signal, context);
    let timeoutId: NodeJS.Timeout;
    const timeoutPromise = new Promise((_, reject) => {
      timeoutId = setTimeout(() => {
        callbackAbortController.abort();
        reject(new Error(`Job execution exceed the timeout of ${queue.maxDurationMs}`));
        logger.warn({ jobIds }, `jobProcessor.process.abortedDueTimeout`);
      }, queue.maxDurationMs);
    });

    await Promise.race([callbackPromise, timeoutPromise]).finally(() => {
      clearTimeout(timeoutId);
    });

    return { shouldMarkAsCompleted };

    function createCallbackContext() {
      return {
        async markJobsAsCompleted(session: Session) {
          shouldMarkAsCompleted = false;
          const affectedRows = await database.markJobsAsCompleted(session, jobIds);
          if (affectedRows < jobIds.length) throw new Error(`Jobs may have already timed out or been cancelled`);
          logger.debug({ jobIds }, `jobProcessor.process.markedJobAsCompletedWithSession`);
        },
      } satisfies CallbackContext;
    }
  }

  async function persistResults(successfulJobIds: string[], failedJobsData: Array<{ ids: string[]; error: Error; jobs: Job[] }>) {
    const terminalJobsToNotify: Array<{ error: Error; job: Job }> = [];

    await database.runWithPoolConnection(async (connection) => {
      await database.runTransaction(async (trx) => {
        if (successfulJobIds.length > 0) {
          await database.markJobsAsCompleted(connectionToSession(trx), successfulJobIds);
          logger.debug({ jobIds: successfulJobIds }, `jobProcessor.jobsMarkedAsCompleted`);
        }

        if (failedJobsData.length > 0) {
          for (const { error, ids, jobs: chunkJobs } of failedJobsData) {
            await database.failJobs(trx, ids, queue.maxRetries, queue.minDelayMs, queue.backoffMultiplier, errorToJson(error));
            logger.error({ error: errorToJson(error), jobIds: ids }, `jobProcessor.processBatch.jobsChunkMarkedAsFailed`);
            const terminalJobs = chunkJobs.filter(isLastAttempt);
            terminalJobs.forEach((j) => {
              terminalJobsToNotify.push({ error, job: j });
            });
          }
        }
      }, connection);
    });

    // Call onJobFailed hooks after transaction is closed
    await Promise.all(
      terminalJobsToNotify.map(async ({ error, job }) => {
        try {
          await options.onJobFailed?.(error, { id: job.id, name: job.name, queueName: queue.name });
        } catch (hookError) {
          logger.error({ error: errorToJson(hookError as Error), jobId: job.id }, `jobProcessor.onJobFailed.error`);
        }
      }),
    );
  }

  function processingResultOf(result: JobExecutionResult, job: Job): JobProcessingResult {
    const failure = result.failed.find(({ ids }) => ids.includes(job.id));
    if (!failure) return { outcome: "completed" };
    return { error: failure.error, outcome: isLastAttempt(job) ? "failed" : "retrying" };
  }

  function isLastAttempt(job: Job) {
    return job.attempts + 1 >= queue.maxRetries;
  }
}

export function connectionToSession(connection: PoolConnection): Session {
  return {
    execute: async (sql: string, parameters: unknown[]) => {
      const [result] = await connection.query(sql, parameters);
      return [result as { affectedRows: number }];
    },
    query: async <TRow = unknown>(sql: string, parameters: unknown[]) => {
      const [rows] = await connection.query(sql, parameters);
      return rows as TRow[];
    },
  };
}

export type JobProcessorOptions = {
  callbackBatchSize: number;
  onJobClaimed?: (job: JobWithQueueName) => void | Promise<void>;
  onJobFailed?: (error: Error, job: { id: string; name: string; queueName: string }) => void | Promise<void>;
  onJobProcessed?: (job: JobWithQueueName, result: JobProcessingResult) => void | Promise<void>;
  pollingBatchSize: number;
  pollingIntervalMs: number;
};

const PAUSED_CACHE_TTL_MS = 5 * 60 * 1000;
