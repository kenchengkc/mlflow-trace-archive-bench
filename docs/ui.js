if (navigator.clipboard?.writeText) {
  for (const example of document.querySelectorAll(".code-example")) {
    const button = example.querySelector("button.copy-code");
    const label = button.querySelector(".copy-label");
    const code = example.querySelector("pre code");
    const initialLabel = label.textContent;
    let reset;

    label.setAttribute("aria-live", "polite");
    button.hidden = false;
    button.addEventListener("click", async () => {
      clearTimeout(reset);
      try {
        await navigator.clipboard.writeText(code.textContent);
        label.textContent = "Copied";
      } catch {
        const range = document.createRange();
        range.selectNodeContents(code);
        const selection = window.getSelection();
        selection.removeAllRanges();
        selection.addRange(range);
        label.textContent = "Copy manually";
      }
      reset = setTimeout(() => { label.textContent = initialLabel; }, 2500);
    });
  }
}

// Sections that moved to their own page keep a link under their old anchor. Follow it.
function followMovedAnchor() {
  const link = document.getElementById(decodeURIComponent(location.hash.slice(1)));
  if (link?.matches("a[data-moved]")) location.replace(link.href);
}
followMovedAnchor();
window.addEventListener("hashchange", followMovedAnchor);

const comparison = document.querySelector(".batch-comparison");
if (comparison) {
  const filters = comparison.querySelector(".batch-filters");
  const scope = filters.querySelector("#experiment-scope");
  const depth = filters.querySelector("#archive-depth");
  const code = comparison.querySelector("code");
  const command = code.textContent;
  function showBatches() {
    for (const body of comparison.querySelectorAll("tbody")) {
      body.hidden = body.dataset.scope !== scope.value || body.dataset.depth !== depth.value;
    }
    const ids = scope.value === "1–8" ? "1,2,3,4,5,6,7,8" : scope.value;
    code.textContent = command.replace(/--scope \S+/, "--scope " + ids)
      .replace(/--archived-pct \d+/, "--archived-pct " + depth.value);
  }
  filters.hidden = false;
  filters.addEventListener("change", showBatches);
  showBatches();
}

const viewer = document.querySelector(".chart-viewer");
if (viewer?.showModal) {
  const fullImage = viewer.querySelector("img");
  for (const link of document.querySelectorAll(".chart-link")) {
    link.setAttribute("aria-haspopup", "dialog");
    link.addEventListener("click", event => {
      if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0) return;
      event.preventDefault();
      const image = link.querySelector("img");
      fullImage.src = image.currentSrc || image.src;
      fullImage.alt = image.alt;
      viewer.querySelector("a").href = fullImage.src;
      viewer.showModal();
      fullImage.parentElement.scrollTo(0, 0);
    });
  }
}

if ("ResizeObserver" in window) {
  const tableSizes = new ResizeObserver(entries => {
    for (const { target } of entries) {
      const wide = target.scrollWidth > target.clientWidth;
      target.classList.toggle("wide", wide);
      target.tabIndex = wide ? 0 : -1;
    }
  });
  document.querySelectorAll(".table-scroll").forEach(table => tableSizes.observe(table));
}

const menu = document.querySelector("details.site-menu");
const compact = matchMedia("(max-width: 52rem)");
if (menu) {
  const pageOutline = document.querySelector("nav.page-outline");
  const guideLinks = menu.querySelector(".site-nav");
  if (pageOutline && guideLinks) {
    const mergedColumns = matchMedia("(max-width: 70rem)");
    const originalPosition = document.createComment("Page outline");
    pageOutline.before(originalPosition);
    const placeOutline = () => {
      const focused = document.activeElement;
      const restoreFocus = pageOutline.contains(focused);
      if (mergedColumns.matches) guideLinks.after(pageOutline);
      else originalPosition.after(pageOutline);
      if (restoreFocus) {
        const focusTarget = compact.matches && !menu.open ? menu.querySelector("summary") : focused;
        focusTarget.focus({ preventScroll: true });
      }
    };
    placeOutline();
    mergedColumns.addEventListener("change", placeOutline);
  }
  const sizeMenu = () => {
    const focusInMenu = menu.contains(document.activeElement);
    menu.open = !compact.matches;
    if (!menu.open && focusInMenu) menu.querySelector("summary").focus({ preventScroll: true });
  };
  sizeMenu();
  compact.addEventListener("change", sizeMenu);
  document.addEventListener("focusin", event => {
    if (compact.matches && menu.open && !menu.contains(event.target)) menu.open = false;
  });
  menu.addEventListener("keydown", event => {
    if (compact.matches && menu.open && event.key === "Escape") {
      menu.open = false;
      menu.querySelector("summary").focus({ preventScroll: true });
    }
  });
  menu.addEventListener("click", (event) => {
    const link = event.target.closest("a[href]");
    if (!compact.matches || !link || event.defaultPrevented || event.metaKey ||
        event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0) return;
    if (link.origin !== location.origin || link.pathname !== location.pathname ||
        link.search !== location.search) return;
    const target = document.getElementById(link.hash.slice(1));
    if (!target) return;

    menu.open = false;
    if (!target.hasAttribute("tabindex")) target.tabIndex = -1;
    target.focus({ preventScroll: true });
  });
}

const outline = [...document.querySelectorAll('nav.page-outline a[href^="#"]')].map(link => ({
  link,
  group: link.closest(".page-outline details"),
  section: document.getElementById(link.hash.slice(1)),
})).filter(entry => entry.section);

if (outline.length) {
  let active;
  let width = innerWidth;
  let atHeading = false;
  function updateOutline() {
    // Keep a linked heading in view when a long article reflows on rotation.
    if (innerWidth !== width && atHeading) active.section.scrollIntoView();
    width = innerWidth;
    const readingLine = parseFloat(getComputedStyle(document.documentElement).scrollPaddingTop) + 8;
    const docHeight = document.documentElement.scrollHeight;
    const atEnd = window.scrollY > 0 && window.scrollY + innerHeight >= docHeight - 2;
    const current = atEnd ? outline[outline.length - 1] :
      outline.filter(entry => entry.section.getBoundingClientRect().top <= readingLine).pop();
    atHeading = current?.link.hash === location.hash &&
      Math.abs(current.section.getBoundingClientRect().top - readingLine) < 16;
    if (current === active) return;
    active?.link.removeAttribute("aria-current");
    current?.link.setAttribute("aria-current", "location");
    if (current?.group && current.group !== active?.group) current.group.open = true;
    active = current;
  }
  updateOutline();
  window.addEventListener("scroll", updateOutline, { passive: true });
  window.addEventListener("resize", updateOutline);
  window.addEventListener("pageshow", updateOutline);
}
