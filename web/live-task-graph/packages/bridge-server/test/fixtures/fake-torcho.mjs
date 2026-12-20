// Stand-in for the torcho CLI in integration tests. Answers only the two read-only
// commands the bridge issues; behaviour is selected with FAKE_TORCHO_MODE=ok|fail|garbage.
import { readFileSync } from 'node:fs';

const args = process.argv.slice(2).filter((arg) => arg !== '--json');
const mode = (process.env.FAKE_TORCHO_MODE ?? 'ok').trim();
const stateFile = process.env.FAKE_TORCHO_STATE;

if (mode === 'fail') {
  process.stderr.write('torcho: core is unreachable\n');
  process.exit(3);
}
if (mode === 'garbage') {
  process.stdout.write('not json');
  process.exit(0);
}
if (!stateFile) {
  process.stderr.write('FAKE_TORCHO_STATE is required\n');
  process.exit(2);
}
const state = JSON.parse(readFileSync(stateFile, 'utf8'));
if (args[0] === 'ls') {
  process.stdout.write(JSON.stringify({ pending_handover: [], runs: state.runs }));
  process.exit(0);
}
if (args[0] === 'graph') {
  process.stdout.write(JSON.stringify(state.report));
  process.exit(0);
}
process.stderr.write(`unexpected args ${args.join(' ')}`);
process.exit(2);
