import { describe, expect, it, vi } from "vitest";
import { MysqlQueue } from "../src";
import { randomUUID } from "node:crypto";

describe("connection", () => {
  it("should process a job connecting with dbConnectionOptions", async () => {
    const instance = MysqlQueue({
      dbConnectionOptions: { database: "serenis", host: "localhost", password: "password", port: 3306, user: "root" },
      loggingLevel: "fatal",
      tablesPrefix: `${randomUUID().slice(-4)}_`,
    });
    const queueName = `queue_${randomUUID()}`;
    await instance.globalInitialize();
    await instance.upsertQueue(queueName);

    const promise = instance.getJobExecutionPromise(queueName);
    const workerCbMock = vi.fn();
    const worker = await instance.work(queueName, workerCbMock);
    const { jobIds } = await instance.enqueue(queueName, { name: "test_job", payload: {} });
    void worker.start();
    await promise;

    await worker.stop();
    expect(workerCbMock).toHaveBeenCalledWith([expect.objectContaining({ id: jobIds[0] })], expect.anything(), expect.anything());

    await instance.globalDestroy();
    await instance.dispose();
  });

  it("should throw when both dbUri and dbConnectionOptions are set", () => {
    expect(() => MysqlQueue({ dbConnectionOptions: { host: "localhost" }, dbUri: "mysql://root:password@localhost:3306/serenis" })).toThrow(
      "Exactly one of dbUri and dbConnectionOptions must be set",
    );
  });

  it("should throw when neither dbUri nor dbConnectionOptions is set", () => {
    expect(() => MysqlQueue({})).toThrow("Exactly one of dbUri and dbConnectionOptions must be set");
  });
});
