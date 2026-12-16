import { num } from "./model.mjs";

export function drawGraph(canvas, samples, latency) {
  const { clientWidth: width, clientHeight: height } = canvas;
  if (!width || !height) return;
  const ratio = window.devicePixelRatio || 1;
  canvas.width = width * ratio;
  canvas.height = height * ratio;
  const ctx = canvas.getContext("2d");
  const palette = getComputedStyle(canvas);
  const color = token => palette.getPropertyValue(token).trim();
  ctx.scale(ratio, ratio);
  const keys = latency ? ["publish_ms", "claim_ms"] : ["publishes", "claims"];
  const peak = Math.max(0, ...samples.flatMap(s => keys.map(k => s[k] ?? 0)));
  const max = latency && peak < 1 ? 1 : Math.max(4, Math.ceil(peak / 4) * 4);
  ctx.font = `11px ${palette.fontFamily}`;
  ctx.fillStyle = color("--muted-foreground");
  ctx.textAlign = "right";
  const left = Math.max(32, ctx.measureText(num(max)).width + 12);
  const right = width - 12;
  const y = v => height - 26 - v / max * (height - 38);
  const x = seconds => right - seconds / 60 * (right - left);
  for (let i = 0; i <= 4; i++) {
    const value = max * i / 4;
    ctx.fillText(num(value), left - 9, y(value) + 3);
    ctx.fillStyle = color("--stroke");
    ctx.fillRect(left, y(value), right - left, 1);
    ctx.fillStyle = color("--muted-foreground");
  }
  ctx.textAlign = "center";
  for (let seconds = 0; seconds <= 60; seconds += 15) {
    ctx.fillText(seconds ? `−${seconds}s` : "Now", x(seconds), height - 5);
  }
  if (!samples.length) return;
  const end = samples.at(-1).at_ms / 1000 + 1;
  for (const [i, key] of keys.entries()) {
    ctx.strokeStyle = ctx.fillStyle = color(i ? "--claimed" : "--published");
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.setLineDash(i ? [5, 3] : []);
    ctx.beginPath();
    let previous;
    for (const sample of samples) {
      const value = sample[key];
      if (value == null) continue;
      const px = x(end - sample.at_ms / 1000);
      const py = y(value);
      if (previous === sample.at_ms - 1000) ctx.lineTo(px, py);
      else ctx.moveTo(px, py);
      if (latency || samples.length === 1) ctx.fillRect(px - 2, py - 2, 4, 4);
      previous = sample.at_ms;
    }
    ctx.stroke();
  }
}
