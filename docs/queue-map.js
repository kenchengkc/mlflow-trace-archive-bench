// Draw one cell per matching trace header from the exported positions in queue-positions.json.
const queues = JSON.parse(document.getElementById("queue-data").textContent);
const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
const number = new Intl.NumberFormat("en-US");

const maps = [...document.querySelectorAll(".queue")].map((element, i) => {
  const { headers, read, returned, gaps } = queues[i];
  let position = 0;
  const eligible = gaps.map(gap => (position += gap) - 1);
  const canvas = element.querySelector("canvas");
  const context = canvas.getContext("2d");
  const label = element.querySelector("[data-read]");
  let columns, width, height, colors, drawn;

  // Fill a run of consecutive headers, wrapping at the end of each row.
  function fill(from, to, color) {
    context.fillStyle = color;
    while (from < to) {
      const row = Math.floor(from / columns);
      const end = Math.min(to, (row + 1) * columns);
      context.fillRect((from - row * columns) * width, row * height, (end - from) * width, height);
      from = end;
    }
  }

  function advance(to) {
    fill(drawn, to, colors.read);
    // Redraw reached traces last because their marks are larger than one cell.
    context.fillStyle = colors.hit;
    for (const at of eligible.slice(0, returned)) {
      if (at >= to) break;
      const column = Math.min(at % columns, columns - 2);
      context.fillRect(column * width, Math.floor(at / columns) * height, 2 * width, Math.max(height, 2 * width));
    }
    drawn = to;
    label.textContent = number.format(to);
  }

  // Cells cover whole device pixels, about one CSS pixel wide, so the map stays sharp at any density.
  function draw(to = read) {
    const available = Math.floor(element.clientWidth * devicePixelRatio);
    if (!available) return;
    width = Math.max(1, Math.round(devicePixelRatio));
    columns = Math.floor(available / width);
    const rows = Math.ceil(headers / columns);
    height = Math.max(width, Math.round(180 * devicePixelRatio / rows));
    canvas.width = columns * width;
    canvas.height = rows * height;
    canvas.style.width = canvas.width / devicePixelRatio + "px";
    const style = getComputedStyle(canvas);
    colors = Object.fromEntries(["read", "hit", "waiting", "unread"].map(name => [name, style.getPropertyValue("--" + name)]));
    fill(0, headers, colors.unread);
    for (const at of eligible) fill(at, at + 1, colors.waiting);
    drawn = 0;
    advance(to);
  }
  return { element, read, draw, advance };
});

let frame;
function finish() {
  cancelAnimationFrame(frame);
  for (const map of maps) map.draw();
}

// Phones also fire resize when the address bar hides, which must not interrupt a replay.
const size = () => maps.map(map => map.element.clientWidth) + "@" + devicePixelRatio;
let drawnSize = size();
finish();
addEventListener("resize", () => {
  if (size() === drawnSize) return;
  drawnSize = size();
  finish();
});
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", finish);

const replay = document.querySelector(".replay");
const status = document.querySelector(".scan [role=status]");
replay.hidden = false;
replay.addEventListener("click", () => {
  cancelAnimationFrame(frame);
  status.textContent = "";
  for (const map of maps) map.draw(0);
  const longest = Math.max(...maps.map(map => map.read));
  const start = performance.now();
  // Both scans advance at the same number of headers per second.
  frame = requestAnimationFrame(function step(now) {
    let progress = Math.min(1, (now - start) / 2600);
    if (reducedMotion.matches) progress = Math.floor(progress * 5) / 5;
    for (const map of maps) map.advance(Math.min(map.read, Math.round(progress * longest)));
    if (progress < 1) frame = requestAnimationFrame(step);
    else status.textContent = "Replay finished. The global scan read " +
      maps.map(map => number.format(map.read)).join(" headers in the first queue and ") + " in the second.";
  });
});
