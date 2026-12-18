import test from "node:test";
import assert from "node:assert/strict";
import { TeamManager } from "../../src/control-plane/team-manager";
import { WorkerManager } from "../../src/runtime/worker-manager";
import { MockWorkerHandle, MockWorkerTransport, waitForMicrotasks } from "../runtime/test-helpers";

async function setup(count: number) {
	const transports: MockWorkerTransport[] = [];
	const workerManager = new WorkerManager(() => {
		const transport = new MockWorkerTransport({ autoCompletePrompt: false });
		transports.push(transport);
		return new MockWorkerHandle(transport);
	});
	const team = new TeamManager({ workerManager });
	const ids: string[] = [];
	for (let index = 0; index < count; index += 1) {
		const { worker } = await team.delegateTask({ title: `Task ${index}`, goal: "work", profileName: "reviewer", cwd: process.cwd() });
		ids.push(worker.workerId);
	}
	const settle = async (index: number) => {
		transports[index]!.completePrompt("headline: done");
		transports[index]!.writeEvent({ type: "agent_settled" });
		await waitForMicrotasks();
		await waitForMicrotasks();
	};
	return { team, ids, transports, settle };
}

test("mode any returns any_terminal with only targets that finish during the wait", async t => {
	const { team, ids, settle } = await setup(3);
	t.after(() => team.dispose());
	await settle(0);
	team.markResultRead(ids[0]!);
	const pending = team.waitForTerminal(ids, { timeoutMs: 1000, mode: "any" });
	await settle(1);
	const result = await pending;
	assert.equal(result.reason, "any_terminal");
	assert.deepEqual(result.finished?.map(worker => worker.workerId), [ids[1]]);
	assert.deepEqual(result.alreadyTerminal, [ids[0]]);
	assert.equal(result.workers.length, 3);
});

test("mode any still reports all_terminal when every target is already terminal", async t => {
	const { team, ids, settle } = await setup(1);
	t.after(() => team.dispose());
	await settle(0);
	const result = await team.waitForTerminal(ids, { timeoutMs: 50, mode: "any" });
	assert.equal(result.reason, "all_terminal");
});

test("an unread terminal target returns already_terminal before waiting on the rest", async t => {
	const { team, ids, settle } = await setup(2);
	t.after(() => team.dispose());
	await settle(0);
	const started = Date.now();
	const result = await team.waitForTerminal(ids, { timeoutMs: 1000 });
	assert.ok(Date.now() - started < 500);
	assert.equal(result.reason, "already_terminal");
	assert.deepEqual(result.unread, [ids[0]]);
});

test("read terminal targets go to alreadyTerminal and the wait covers the rest", async t => {
	const { team, ids, settle } = await setup(2);
	t.after(() => team.dispose());
	await settle(0);
	team.markResultRead(ids[0]!);
	assert.equal((await team.waitForTerminal(ids, { timeoutMs: 20 })).reason, "timeout");
	const pending = team.waitForTerminal(ids, { timeoutMs: 1000 });
	await settle(1);
	const result = await pending;
	assert.equal(result.reason, "all_terminal");
	assert.deepEqual(result.alreadyTerminal, [ids[0]]);
	assert.deepEqual(result.unread, [ids[1]]);
});

test("all_terminal lists unread targets and becomes empty once results are read", async t => {
	const { team, ids, settle } = await setup(2);
	t.after(() => team.dispose());
	await settle(0);
	await settle(1);
	assert.deepEqual((await team.waitForTerminal(ids)).unread, ids);
	team.markResultRead(ids[1]!);
	assert.deepEqual((await team.waitForTerminal(ids)).unread, [ids[0]]);
	team.markResultRead(ids[0]!);
	assert.deepEqual((await team.waitForTerminal(ids)).unread, []);
});

test("markResultRead ignores non-terminal workers", async t => {
	const { team, ids, settle } = await setup(1);
	t.after(() => team.dispose());
	team.markResultRead(ids[0]!);
	await settle(0);
	assert.deepEqual((await team.waitForTerminal(ids)).unread, ids);
});

test("messaging a read worker clears its read mark for the next result", async t => {
	const { team, ids, settle, transports } = await setup(2);
	t.after(() => team.dispose());
	await settle(0);
	team.markResultRead(ids[0]!);
	await team.messageWorker(ids[0]!, "one more thing");
	assert.equal(team.getWorkerStatus(ids[0]!)?.status, "running");
	transports[0]!.writeEvent({ type: "agent_settled" });
	await waitForMicrotasks();
	await waitForMicrotasks();
	const result = await team.waitForTerminal(ids, { timeoutMs: 1000 });
	assert.equal(result.reason, "already_terminal");
	assert.deepEqual(result.unread, [ids[0]]);
});

test("restored workers count as read so stale results never block a wait", async t => {
	const { team, ids, settle } = await setup(2);
	t.after(() => team.dispose());
	await settle(0);
	const restored = new TeamManager({ workerManager: new WorkerManager(() => new MockWorkerHandle(new MockWorkerTransport())) });
	t.after(() => restored.dispose());
	// Persistence maps live workers to exited before TeamManager.restore.
	const state = team.snapshot();
	state.activeWorkers[ids[1]!]!.status = "exited";
	restored.restore(state);
	const result = await restored.waitForTerminal(ids, { timeoutMs: 20 });
	assert.equal(result.reason, "all_terminal");
	assert.deepEqual(result.unread, []);
});

test("checkUserInput at wait start returns user_input immediately", async t => {
	const { team, ids } = await setup(1);
	t.after(() => team.dispose());
	const result = await team.waitForTerminal(ids, { timeoutMs: 1000, checkUserInput: () => ({ via: "pending_messages" }) });
	assert.equal(result.reason, "user_input");
	assert.deepEqual(result.userInput, { via: "pending_messages" });
	assert.equal(result.workers[0]?.status, "running");
});

test("checkUserInput is polled while waiting and stops after the wait finishes", async t => {
	const { team, ids, settle } = await setup(2);
	t.after(() => team.dispose());
	let input: { via: "input_event"; streamingBehavior: "steer" } | undefined;
	const started = Date.now();
	const pending = team.waitForTerminal([ids[0]!], { timeoutMs: 2000, userInputPollMs: 10, checkUserInput: () => input });
	setTimeout(() => { input = { via: "input_event", streamingBehavior: "steer" }; }, 30);
	const result = await pending;
	assert.equal(result.reason, "user_input");
	assert.deepEqual(result.userInput, { via: "input_event", streamingBehavior: "steer" });
	assert.ok(Date.now() - started < 1000);

	let calls = 0;
	const second = team.waitForTerminal([ids[1]!], { timeoutMs: 2000, userInputPollMs: 10, checkUserInput: () => { calls += 1; return undefined; } });
	await settle(1);
	assert.equal((await second).reason, "all_terminal");
	const after = calls;
	await new Promise(resolve => setTimeout(resolve, 50));
	assert.equal(calls, after);
});

async function wake(team: TeamManager, transports: MockWorkerTransport[], index: number, id: string) {
	await team.messageWorker(id, "one more thing");
	assert.equal(team.getWorkerStatus(id)?.status, "running");
	return async () => {
		transports[index]!.writeEvent({ type: "agent_settled" });
		await waitForMicrotasks();
		await waitForMicrotasks();
	};
}

test("a read target woken during the wait holds all_terminal open and leaves alreadyTerminal", async t => {
	const { team, ids, settle, transports } = await setup(2);
	t.after(() => team.dispose());
	await settle(0);
	team.markResultRead(ids[0]!);
	const pending = team.waitForTerminal(ids, { timeoutMs: 1000 });
	const settleAgain = await wake(team, transports, 0, ids[0]!);
	await settle(1);
	let done = false;
	void pending.then(() => { done = true; });
	await new Promise(resolve => setTimeout(resolve, 30));
	assert.equal(done, false, "a running target must keep the wait open");
	await settleAgain();
	const result = await pending;
	assert.equal(result.reason, "all_terminal");
	assert.ok(result.workers.every(worker => worker.status === "idle"));
	assert.equal(result.alreadyTerminal, undefined);
	assert.deepEqual(result.unread, ids);
});

test("a woken read target is not reported as alreadyTerminal while running", async t => {
	const { team, ids, settle, transports } = await setup(2);
	t.after(() => team.dispose());
	await settle(0);
	team.markResultRead(ids[0]!);
	const pending = team.waitForTerminal(ids, { timeoutMs: 50 });
	await wake(team, transports, 0, ids[0]!);
	const result = await pending;
	assert.equal(result.reason, "timeout");
	assert.equal(result.alreadyTerminal, undefined);
});

test("mode any counts a read target that is woken and finishes again", async t => {
	const { team, ids, settle, transports } = await setup(2);
	t.after(() => team.dispose());
	await settle(0);
	team.markResultRead(ids[0]!);
	const pending = team.waitForTerminal(ids, { timeoutMs: 1000, mode: "any" });
	const settleAgain = await wake(team, transports, 0, ids[0]!);
	await settleAgain();
	const result = await pending;
	assert.equal(result.reason, "any_terminal");
	assert.deepEqual(result.finished?.map(worker => worker.workerId), [ids[0]]);
	assert.equal(result.alreadyTerminal, undefined);
});

test("mode any returns any_terminal when the last active target finishes", async t => {
	const { team, ids, settle } = await setup(2);
	t.after(() => team.dispose());
	await settle(0);
	team.markResultRead(ids[0]!);
	const pending = team.waitForTerminal(ids, { timeoutMs: 1000, mode: "any" });
	await settle(1);
	const result = await pending;
	assert.equal(result.reason, "any_terminal");
	assert.deepEqual(result.finished?.map(worker => worker.workerId), [ids[1]]);
	assert.deepEqual(result.alreadyTerminal, [ids[0]]);
});

for (const end of ["abort", "timeout"] as const) {
	test(`user input polling stops after ${end}`, async t => {
		const { team, ids } = await setup(1);
		t.after(() => team.dispose());
		const controller = new AbortController();
		let calls = 0;
		const pending = team.waitForTerminal(ids, {
			timeoutMs: end === "timeout" ? 40 : 5000, signal: controller.signal, userInputPollMs: 5,
			checkUserInput: () => { calls += 1; return undefined; },
		});
		if (end === "abort") setTimeout(() => controller.abort(), 40);
		assert.equal((await pending).reason, end === "abort" ? "aborted" : "timeout");
		assert.ok(calls > 1, "polling ran while waiting");
		const after = calls;
		await new Promise(resolve => setTimeout(resolve, 50));
		assert.equal(calls, after);
	});
}
