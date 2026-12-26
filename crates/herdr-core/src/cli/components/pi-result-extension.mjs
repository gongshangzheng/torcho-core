export default function torchoPiResult(pi) {
  let finalText;
  let delivered;

  const textOf = (message) => {
    if (message?.role !== "assistant") return "";
    return (message.content ?? [])
      .filter((block) => block.type === "text")
      .map((block) => block.text)
      .join("\n")
      .trim();
  };

  pi.on("agent_before_settle", (event) => {
    if (event.outcome !== "completed") return;
    for (let index = event.context.contextMessages.length - 1; index >= 0; index -= 1) {
      const message = event.context.contextMessages[index];
      const text = textOf(message);
      if (message?.role === "assistant" && text) {
        finalText = text;
        delivered = false;
        return;
      }
    }
    finalText = undefined;
  });

  pi.on("agent_settled", async (event, ctx) => {
    if (event.aborted) {
      finalText = undefined;
      return;
    }
    if (delivered || !finalText) return;
    const caller = process.env.HC_TERMINAL_ID;
    const socket = process.env.HC_TERMINAL_SOCKET;
    const runId = process.env.TORCHO_RUN_ID;
    if (!caller || !socket || !runId) return;
    delivered = true;
    const result = await pi.exec("torcho", ["send", "--parent", finalText], {
      timeout: 10000,
    });
    finalText = undefined;
    if (result.code !== 0) {
      const detail = result.stderr?.trim() || `exit code ${result.code}`;
      ctx.ui.notify(`Torcho result delivery failed: ${detail}`, "error");
    }
  });
}
