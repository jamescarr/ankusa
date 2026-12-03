#!/usr/bin/env node
// Fail when a generated Excalidraw scene draws text over text, an arrow through
// text that is not its own, or text that sticks out of its frame (Excalidraw clips
// it in the PNG): the defects the generator's --strict does not report (it checks
// arrows and labels against node boxes only).
//
//     node scripts/docs/diagram_audit.mjs <scene.excalidraw>...
//
// Reads the scenes `.mise/tasks/docs/diagrams` builds from docs/diagrams/*.spec.json.
// Exit 0 clean, 1 findings, 2 usage or unreadable scene.
//
// Geometry is the scene's own: a text element's box is the generator's size
// estimate (0.6 em per character, 1.25 line height), which runs about 10% wider
// than Excalifont and carries 1.5 px or more of leading above and below the
// glyphs. SLACK is that leading: boxes that intersect by no more than SLACK in
// either axis, and lines that only graze a box's outer SLACK, do not put ink on
// ink.

import fs from "node:fs";

const SLACK = 2;

const box = (e) => [e.x, e.y, e.x + e.width, e.y + e.height];
const quote = (e) => JSON.stringify(e.text.replace(/\n/g, " / "));

/** Liang-Barsky: does segment p-q pass through the open box b? */
function segmentHits(p, q, [x0, y0, x1, y1]) {
  const dx = q[0] - p[0];
  const dy = q[1] - p[1];
  let t0 = 0;
  let t1 = 1;
  for (const [d, r] of [
    [-dx, p[0] - x0],
    [dx, x1 - p[0]],
    [-dy, p[1] - y0],
    [dy, y1 - p[1]],
  ]) {
    if (d === 0) {
      if (r <= 0) return false;
    } else if (d < 0) t0 = Math.max(t0, r / d);
    else t1 = Math.min(t1, r / d);
  }
  return t0 < t1;
}

function audit(scene) {
  const els = scene.elements.filter((e) => !e.isDeleted);
  // the legend is a fixed grid below the content; nothing routes through it
  const texts = els.filter((e) => e.type === "text" && !e.id.startsWith("legend"));
  const findings = [];
  for (let i = 0; i < texts.length; i++) {
    for (let j = i + 1; j < texts.length; j++) {
      const [a, b] = [box(texts[i]), box(texts[j])];
      const ox = Math.min(a[2], b[2]) - Math.max(a[0], b[0]);
      const oy = Math.min(a[3], b[3]) - Math.max(a[1], b[1]);
      if (ox > SLACK && oy > SLACK) {
        findings.push(
          `text over text: ${texts[i].id} ${quote(texts[i])} and ${texts[j].id} ${quote(texts[j])} overlap ${Math.round(ox)}x${Math.round(oy)} px`,
        );
      }
    }
  }
  // Excalidraw clips a frame's members to the frame when it exports, so text that sticks out of its
  // own frame is cut off in the PNG
  const frames = new Map(els.filter((e) => e.type === "frame").map((e) => [e.id, e]));
  for (const t of texts) {
    const f = frames.get(t.frameId);
    if (!f) continue;
    const out = Math.max(f.x - t.x, t.x + t.width - (f.x + f.width), f.y - t.y, t.y + t.height - (f.y + f.height));
    if (out > 1) findings.push(`text cut off by its frame: ${t.id} ${quote(t)} sticks out of ${f.id} by ${Math.round(out)} px`);
  }
  // spec edges are `e:<index>`; glyph arrows inside a node are `n:<id>:i<k>`
  for (const arrow of els.filter((e) => e.type === "arrow" && /^e:\d+$/.test(e.id))) {
    const pts = arrow.points.map(([x, y]) => [arrow.x + x, arrow.y + y]);
    const ends = [arrow.startBinding?.elementId, arrow.endBinding?.elementId];
    for (const t of texts) {
      if (t.id === `${arrow.id}:lbl`) continue;
      // text bound inside a node box: the generator already reports `crosses node`
      if (t.containerId?.startsWith("n:")) continue;
      // a vertical arrow leaves through its own node's caption and enters past its badges
      if (ends.some((id) => id && (t.id === id || t.id.startsWith(`${id}:`)))) continue;
      const [x0, y0, x1, y1] = box(t);
      const inner = [x0 + SLACK, y0 + SLACK, x1 - SLACK, y1 - SLACK];
      if (pts.slice(1).some((q, k) => segmentHits(pts[k], q, inner))) {
        findings.push(`arrow through text: ${arrow.id} crosses ${t.id} ${quote(t)}`);
      }
    }
  }
  // an arrow or line is anchored at its first point and its points may run left or up
  const xs = els.flatMap((e) => (e.points ? e.points.map(([x]) => e.x + x) : [e.x, e.x + e.width]));
  const ys = els.flatMap((e) => (e.points ? e.points.map(([, y]) => e.y + y) : [e.y, e.y + e.height]));
  const size = els.length ? [Math.max(...xs) - Math.min(...xs), Math.max(...ys) - Math.min(...ys)].map(Math.round) : [0, 0];
  return { findings, size };
}

function main(paths) {
  if (!paths.length) {
    process.stderr.write("usage: node diagram_audit.mjs <scene.excalidraw>...\n");
    return 2;
  }
  let bad = 0;
  for (const p of paths) {
    let scene;
    try {
      scene = JSON.parse(fs.readFileSync(p, "utf8"));
    } catch (err) {
      process.stderr.write(`error: ${p}: ${err.message}\n`);
      return 2;
    }
    const { findings, size } = audit(scene);
    for (const f of findings) process.stderr.write(`overlap: ${f}\n`);
    process.stdout.write(`audit: ${p}: ${size[0]}x${size[1]}, ${findings.length} overlaps\n`);
    if (findings.length) bad++;
  }
  return bad ? 1 : 0;
}

process.exit(main(process.argv.slice(2)));
