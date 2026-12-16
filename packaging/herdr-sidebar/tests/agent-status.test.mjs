import test from "node:test";
import assert from "node:assert/strict";
import { activeStatus, buildAgentModel } from "../mods/sheet-side-roles/agent-status.js";

const torcho = title => ({
  "torcho.role": "worker",
  "torcho.perm": "worker",
  "torcho.run": title,
  "torcho.title": title,
});

function agent(address, status, parent = null, { labels = {}, state = "live" } = {}) {
  return { address, status, parent, labels, state, agent: true };
}

function helper(address, parent, status = null, { labels = {}, state = "live", pane = null } = {}) {
  return { address, status, parent, labels, state, pane, agent: false };
}

function build(terminals) {
  const list = terminals.filter(t => t.agent).map(({ address, status }) => ({ address, status }));
  const all = terminals.map(({ agent, ...terminal }) => terminal);
  const parentOf = new Map(all.map(t => [t.address, t.parent]));
  const model = buildAgentModel(list, all, parentOf);
  const row = address => list.find(a => a.address === address);
  return { model, row };
}

test("a finished parent with live torcho children is Background, not Idle", () => {
  const { model, row } = build([
    agent("t27k", "idle"),
    agent("t2cq", "idle", "t27k", { labels: torcho("planner") }),
    helper("t2dj", "t27k", null, { labels: torcho("worker-a") }),
    helper("t2dk", "t27k", null, { labels: torcho("worker-b") }),
  ]);
  const parent = row("t27k");
  assert.equal(model.status(parent), "idle");
  assert.equal(model.belowOf(parent).background, true);
  assert.equal(model.belowOf(parent).count, 3);
  assert.equal(model.sectionOf(parent), "background");
  assert.equal(model.parkState(parent), "working");
});

test("higher priorities are not overridden by live descendants", () => {
  const cases = [
    ["working", [helper("h", "p", null, { labels: torcho("job") })], "working"],
    ["blocked", [helper("h", "p", null, { labels: torcho("job") })], "blocked"],
    ["done", [helper("h", "p", null, { labels: torcho("job") })], "done"],
    ["idle", [agent("c", "working", "p", { labels: torcho("child") })], "working"],
    ["idle", [agent("c", "blocked", "p", { labels: torcho("child") })], "blocked"],
    ["idle", [agent("c", "done", "p", { labels: torcho("child") })], "done"],
    ["idle", [helper("h", "p", "working", { labels: torcho("job") })], "working"],
    ["idle", [helper("h", "p", "blocked", { labels: torcho("job") })], "blocked"],
    ["idle", [], "idle"],
  ];
  for (const [status, descendants, expected] of cases) {
    const { model, row } = build([agent("p", status, null, { labels: torcho("parent") }), ...descendants]);
    assert.equal(model.sectionOf(row("p")), expected, `${status} with ${JSON.stringify(descendants)}`);
  }
});

test("herdr.bg labels keep their Background and priority behavior", () => {
  const withLabel = build([agent("p", "idle", null, { labels: { "herdr.bg": "1" } })]);
  assert.equal(withLabel.model.sectionOf(withLabel.row("p")), "background");

  const childLabel = build([
    agent("p", "idle"),
    agent("c", "idle", "p", { labels: { "herdr.bg": "1" } }),
  ]);
  assert.equal(childLabel.model.sectionOf(childLabel.row("p")), "background");

  for (const value of ["", "0", "false", "no", "off"]) {
    const { model, row } = build([agent("p", "idle", null, { labels: { "herdr.bg": value } })]);
    assert.equal(model.sectionOf(row("p")), "idle", value);
  }

  const working = build([
    agent("p", "working", null, { labels: { "herdr.bg": "1" } }),
    agent("c", "working", "p", { labels: torcho("child") }),
  ]);
  assert.equal(working.model.sectionOf(working.row("p")), "working");
});

test("finished or non-live children do not count as background", () => {
  const finishedHelper = build([
    agent("p", "idle"),
    helper("h", "p", null, { labels: torcho("job"), state: "finished" }),
  ]);
  assert.equal(finishedHelper.model.sectionOf(finishedHelper.row("p")), "idle");
  assert.equal(finishedHelper.model.belowOf(finishedHelper.row("p")).background, false);
  assert.equal(finishedHelper.model.belowOf(finishedHelper.row("p")).count, 0);

  const finishedAgent = build([
    agent("p", "idle"),
    agent("c", "idle", "p", { labels: { ...torcho("child"), "herdr.bg": "1" }, state: "finished" }),
  ]);
  assert.equal(finishedAgent.model.sectionOf(finishedAgent.row("p")), "idle");
  assert.equal(finishedAgent.model.belowOf(finishedAgent.row("p")).background, false);
});

test("folded nested helper subtrees still contribute status and Background", () => {
  const { model, row } = build([
    agent("p", "idle"),
    agent("c", "idle", "p", { labels: torcho("planner") }),
    helper("h1", "p", null, { labels: torcho("outer") }),
    helper("h2", "h1", null, { labels: torcho("inner") }),
    helper("h3", "p", null, { labels: torcho("last") }),
  ]);
  const helpers = model.helpers.get("p");
  assert.equal(helpers.length, 3);
  assert.deepEqual(helpers.map(h => h.terminal.address), ["h1", "h2", "h3"]);
  assert.deepEqual(helpers.map(h => h.lines), [["├"], ["│", "└"], ["└"]]);
  assert.equal(model.nested.has("h1"), true);
  assert.equal(model.nested.has("h2"), true);
  const parent = row("p");
  assert.equal(model.belowOf(parent).count, 4);
  assert.equal(model.belowOf(parent).background, true);
  assert.equal(model.sectionOf(parent), "background");
  assert.deepEqual(helpers.map(h => h.status), ["running", "running", "running"]);
});

test("pane-less and pane-bearing live helpers show running with the working spinner", () => {
  const { model } = build([
    agent("p", "idle", null, { labels: torcho("parent") }),
    helper("h-no-pane", "p", null, { labels: torcho("executor"), pane: null }),
    helper("h-pane", "p", "working", { labels: torcho("executor"), pane: "pane-1" }),
  ]);
  const rows = model.helpers.get("p");
  assert.deepEqual(rows.map(row => [row.terminal.address, row.terminal.pane, row.status]), [
    ["h-no-pane", null, "running"],
    ["h-pane", "pane-1", "working"],
  ]);
  for (const row of rows) assert.equal(activeStatus(row.status), true);
  for (const status of ["idle", "done", "blocked", "background", null]) {
    assert.equal(activeStatus(status), false, String(status));
  }
});

test("helper rows distinguish running, working, idle, done and blocked", () => {
  const { model } = build([
    agent("p", "working", null, { labels: torcho("parent") }),
    helper("h-run", "p", null, { labels: torcho("executor") }),
    helper("h-work", "p", "working", { labels: torcho("executor") }),
    helper("h-idle", "p", "idle", { labels: torcho("executor") }),
    helper("h-done", "p", "done", { labels: torcho("executor") }),
    helper("h-blocked", "p", "blocked", { labels: torcho("executor") }),
    helper("h-error", "p", "error", { labels: torcho("executor") }),
  ]);
  assert.deepEqual(model.helpers.get("p").map(row => [row.terminal.address, row.status]), [
    ["h-run", "running"],
    ["h-work", "working"],
    ["h-idle", "idle"],
    ["h-done", "done"],
    ["h-blocked", "blocked"],
    ["h-error", "blocked"],
  ]);
});

test("helper states keep the #107 section priorities", () => {
  const cases = [
    ["idle", [helper("h", "p", null, { labels: torcho("executor") })], "background"],
    ["idle", [helper("h", "p", "idle", { labels: torcho("executor") })], "background"],
    ["idle", [helper("h", "p", "done", { labels: torcho("executor") })], "background"],
    ["idle", [helper("h", "p", "blocked", { labels: torcho("executor") })], "blocked"],
    ["working", [helper("h", "p", "idle", { labels: torcho("executor") })], "working"],
    ["done", [helper("h", "p", null, { labels: torcho("executor") })], "done"],
  ];
  for (const [status, children, expected] of cases) {
    const { model, row } = build([agent("p", status, null, { labels: torcho("parent") }), ...children]);
    assert.equal(model.sectionOf(row("p")), expected, `${status} with ${JSON.stringify(children)}`);
  }
});

test("helper status follows terminal changes and finished rows stay excluded", () => {
  const parent = agent("p", "idle", null, { labels: torcho("parent") });
  const statusFor = (status, options) => build([parent, helper("h", "p", status, { labels: torcho("executor"), ...options })]);
  assert.equal(statusFor(null).model.helpers.get("p")[0].status, "running");
  assert.equal(statusFor("working").model.helpers.get("p")[0].status, "working");
  assert.equal(statusFor("idle").model.helpers.get("p")[0].status, "idle");
  assert.equal(statusFor("blocked").model.helpers.get("p")[0].status, "blocked");
  const finished = statusFor(null, { state: "finished" });
  assert.equal(finished.model.helpers.get("p").length, 0);
  assert.equal(finished.model.sectionOf(finished.row("p")), "idle");
  assert.equal(finished.model.belowOf(finished.row("p")).count, 0);
});

test("missing helper data degrades without inventing a parent or a finished row", () => {
  const { model, row } = build([
    agent("p", "idle", null, { labels: torcho("parent") }),
    { address: "h1", parent: "p", state: "live", agent: false },
    helper("h2", "missing-parent", null, { labels: torcho("orphan") }),
    { address: "h3", parent: "p", state: "finished", agent: false },
    { address: "h4", parent: "p", state: "live", status: "", labels: {}, agent: false },
  ]);
  assert.deepEqual(model.helpers.get("p").map(entry => [entry.terminal.address, entry.status]), [
    ["h1", "running"],
    ["h4", "running"],
  ]);
  assert.equal(model.helpers.get("missing-parent"), undefined);
  assert.equal(model.belowOf(row("p")).count, 2);
  assert.equal(model.sectionOf(row("p")), "background");
});
