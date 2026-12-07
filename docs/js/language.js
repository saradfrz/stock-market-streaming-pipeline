const englishText = window.slideEnglishTextTranslations || {};
const slideText = [];

document.querySelectorAll(".slide").forEach((slide) => {
  const walker = document.createTreeWalker(
    slide,
    NodeFilter.SHOW_TEXT,
    {
      acceptNode(node) {
        if (!node.nodeValue.trim()) return NodeFilter.FILTER_REJECT;
        if (node.parentElement.closest("pre, code, script, style, .copy-pt, .copy-en"))
          return NodeFilter.FILTER_REJECT;
        return NodeFilter.FILTER_ACCEPT;
      },
    },
  );
  let node;
  while ((node = walker.nextNode())) {
    slideText.push({
      node,
      original: node.nodeValue,
      english: englishText[slide.id]?.[node.nodeValue.trim().replace(/\s+/g, " ")],
    });
  }
});

function setLanguage(language) {
  const selected = language === "pt" ? "pt" : "en";
  const langAttribute = selected === "pt" ? "pt-BR" : "en";
  document.documentElement.lang = langAttribute;
  document.querySelectorAll(".slide").forEach((slide) => {
    slide.lang = langAttribute;
    slide.querySelectorAll("[lang]").forEach((element) => {
      element.lang = langAttribute;
    });
  });
  slideText.forEach(({ node, original, english }) => {
    const text = selected === "en" && english !== undefined ? english : original.trim();
    const leading = original.match(/^\s*/)[0];
    const trailing = original.match(/\s*$/)[0];
    node.nodeValue = leading + text + trailing;
  });
  document.dispatchEvent(
    new CustomEvent("language-change", { detail: { language: selected } }),
  );
}

window.setLanguage = setLanguage;
setLanguage("en");
