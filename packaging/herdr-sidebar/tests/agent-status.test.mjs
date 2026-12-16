import test from "node:test";
import assert from "node:assert/strict";
import { buildAgentModel } from "../mods/sheet-side-roles/agent-status.js";

const torcho = title => ({
  "torcho.role": "worker",
  "torcho.perm": "worker",
  "torcho.run": title,
  "torcho.title": title,
});

function agent(address, status, parent = null, { labels = {}, state = "live" } = {}) {
  return { address, status, parent, labels, state, agent: true };
}

function helper(address, parent, status = null, { labels = {}, state = "live" } = {}) {
  return { address, status, parent, labels, state, agent: false };
}

function build(terminals) {
  const list = terminals.filter(t => t.agent).map(({ address, status }) => ({ address, status }));
  const all = terminals.map(t => ({
    address: t.address,
    parent: t.parent,
    state: t.state,
    status: t.status,
    labels: t.labels,
  }));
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
});
