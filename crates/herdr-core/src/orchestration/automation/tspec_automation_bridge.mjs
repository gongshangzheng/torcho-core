import * as fs from 'node:fs';
import { pathToFileURL } from 'node:url';

async function main() {
  const argv = process.argv.slice(1);
  const [modulePath, action, checkout, automationId] = argv[0]?.endsWith('tspec_automation_bridge.mjs') ? argv.slice(1) : argv;
  if (!modulePath || !action || !checkout) throw new Error('internal automation bridge requires a module, action, and checkout');
  if (!fs.existsSync(modulePath)) throw new Error(`tspec automation module is missing: ${modulePath}`);
  const automation = await import(pathToFileURL(modulePath).href);
  if (action === 'list') {
    const result = await automation.listAutomations(checkout);
    process.stdout.write(JSON.stringify(result));
    return;
  }
  if (action === 'show') {
    if (!automationId) throw new Error('internal automation bridge requires an automation id for show');
    const result = await automation.loadAutomation(checkout, automationId);
    process.stdout.write(JSON.stringify(result));
    return;
  }
  throw new Error(`unknown automation bridge action: ${action}`);
}

main().catch((error) => {
  process.stderr.write(String(error?.stack ?? error?.message ?? error));
  process.exitCode = 1;
});
