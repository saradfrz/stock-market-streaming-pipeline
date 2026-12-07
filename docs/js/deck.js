const $ = (s) => document.querySelector(s),
  slides = [...document.querySelectorAll(".slide")];
let current = 1;
function updateTitle() {
  document.title =
    current +
    " / " +
    slides.length +
    " · " +
    slides[current - 1].querySelector("h1").textContent;
}
// Display the selected slide and synchronize the toolbar and URL.
function go(n) {
  n = Math.min(slides.length, Math.max(1, Number(n) || 1));
  slides.forEach((s, i) => (s.hidden = i !== n - 1));
  current = n;
  document.dispatchEvent(new Event("slide-change"));
  history.replaceState(null, "", "#slide-" + n);
  updateTitle();
  window.scrollTo(0, 0);
}
const initial = () =>
  go(Number(location.hash.match(/^#slide-(\d+)$/)?.[1]) || 1);
initial();
window.addEventListener("hashchange", initial);
document.addEventListener("language-change", updateTitle);
document.addEventListener("keydown", (e) => {
  if (
    document.querySelector("dialog[open]") ||
    /SELECT|INPUT|TEXTAREA/.test(e.target.tagName) ||
    e.altKey ||
    e.ctrlKey ||
    e.metaKey ||
    e.target.closest(".palette")
  )
    return;
  let n = {
    ArrowRight: current + 1,
    PageDown: current + 1,
    ArrowLeft: current - 1,
    PageUp: current - 1,
    Home: 1,
    End: slides.length,
  }[e.key];
  if (n) {
    e.preventDefault();
    go(n);
  }
});
// Open and filter the file and Spark references.
const ref = $("#refDialog");
function index(mode) {
  $("#codeRefs").hidden = mode !== "code";
  $("#sparkRefs").hidden = mode !== "spark";
  $("#refTitle").textContent =
    mode === "code" ? "Project files and functions" : "Spark operations";
  $("#find").value = "";
  ref.querySelectorAll("details").forEach((d) => {
    d.hidden = false;
    d.open = false;
  });
  ref.showModal();
  $("#find").focus();
}
$("#find").oninput = (e) => {
  const q = e.target.value.trim().toLowerCase();
  ref.querySelectorAll("details").forEach((d) => {
    d.hidden = !d.textContent.toLowerCase().includes(q);
    d.open = !!q && !d.hidden;
  });
};
// Render event-time sliding windows, not a fixed trade-count frame.
const frameEnd = $("#frameEnd");
const timeWindowRows = $("#timeWindowRows");
const frameInfo = $("#frameInfo");
if (frameEnd && timeWindowRows && frameInfo) {
  function frame() {
    const start = Number(frameEnd.value);
    const pt = document.documentElement.lang.startsWith("pt");
    timeWindowRows.replaceChildren();
    for (const offset of [0, 15, 30, 45]) {
      const row = document.createElement("div");
      row.className = "time-window-row";
      const label = document.createElement("span");
      label.textContent = `${offset}–${offset + 60}s`;
      const track = document.createElement("div");
      track.className = "time-window-track";
      const bar = document.createElement("span");
      bar.className = "time-window-bar" + (offset === start ? " selected" : "");
      bar.style.left = `${offset / 105 * 100}%`;
      bar.style.width = `${60 / 105 * 100}%`;
      track.append(bar); row.append(label, track); timeWindowRows.append(row);
    }
    frameInfo.textContent = pt
      ? `Janela [${start}s, ${start + 60}s) · duração 60s · avanço 15s`
      : `Window [${start}s, ${start + 60}s) · duration 60s · slide 15s`;
  }
  frameEnd.addEventListener("input", frame);
  document.addEventListener("language-change", frame);
  frame();
}
