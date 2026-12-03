import { chunk } from "./utils";
import { Job } from "./types";

export async function executeJobsConcurrently(
  jobs: Job[],
  callbackBatchSize: number,
  workerAbortSignal: AbortSignal,
  executeFn: ExecuteJobChunkCallback,
): Promise<JobExecutionResult> {
  const chunks = chunk(jobs, callbackBatchSize);
  const chunkAbortControllers = chunks.map(() => new AbortController());

  function abortAllChunks() {
    chunkAbortControllers.forEach((controller) => controller.abort());
  }
  workerAbortSignal.addEventListener("abort", abortAllChunks);

  try {
    const executions = await Promise.all(chunks.map((chunkJobs, index) => executeChunk(chunkJobs, chunkAbortControllers[index])));

    return groupExecutions(chunks, executions);
  } finally {
    workerAbortSignal.removeEventListener("abort", abortAllChunks);
  }

  async function executeChunk(chunkJobs: Job[], abortController: AbortController): Promise<ChunkExecution> {
    const startedAt = performance.now();
    try {
      const value = await executeFn(
        chunkJobs,
        chunkJobs.map((j) => j.id),
        abortController,
      );
      return { durationMs: performance.now() - startedAt, result: { status: "fulfilled", value } };
    } catch (reason) {
      return { durationMs: performance.now() - startedAt, result: { reason, status: "rejected" } };
    }
  }
}

function groupExecutions(chunks: Job[][], executions: ChunkExecution[]): JobExecutionResult {
  const successful: { jobs: Job[]; ids: string[] } = { ids: [], jobs: [] };
  const manuallyCompleted: { jobs: Job[]; ids: string[] } = { ids: [], jobs: [] };
  const failed: Array<{ jobs: Job[]; ids: string[]; error: Error }> = [];
  const durationsMs = new Map<string, number>();

  executions.forEach(({ durationMs, result }, i) => {
    const chunkJobs = chunks[i];
    const chunkJobIds = chunkJobs.map((j) => j.id);
    chunkJobIds.forEach((id) => durationsMs.set(id, durationMs));

    if (result.status === "fulfilled") {
      if (result.value.shouldMarkAsCompleted) {
        successful.jobs.push(...chunkJobs);
        successful.ids.push(...chunkJobIds);
      } else {
        manuallyCompleted.jobs.push(...chunkJobs);
        manuallyCompleted.ids.push(...chunkJobIds);
      }
    } else {
      failed.push({
        error: result.reason as Error,
        ids: chunkJobIds,
        jobs: chunkJobs,
      });
    }
  });

  return { durationsMs, failed, manuallyCompleted, successful };
}

type ChunkExecution = {
  durationMs: number;
  result: PromiseSettledResult<{ shouldMarkAsCompleted: boolean }>;
};

export type JobExecutionResult = {
  successful: {
    jobs: Job[];
    ids: string[];
  };
  manuallyCompleted: {
    jobs: Job[];
    ids: string[];
  };
  failed: {
    jobs: Job[];
    ids: string[];
    error: Error;
  }[];
  durationsMs: Map<string, number>;
};

export type ExecuteJobChunkCallback = (
  jobs: Job[],
  jobIds: string[],
  abortController: AbortController,
) => Promise<{ shouldMarkAsCompleted: boolean }>;
