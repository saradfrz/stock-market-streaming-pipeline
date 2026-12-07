const { useEffect, useRef, useState } = React;
const headerSlides = [...document.querySelectorAll(".slide")];
const Icon = ({ name }) =>
  /* @__PURE__ */ React.createElement("i", {
    "aria-hidden": "true",
    className: "bi bi-" + name,
  });
function Header() {
  const [active, setActive] = useState(current),
    [panel, setPanel] = useState(""),
    [query, setQuery] = useState(""),
    [language, setLanguageState] = useState("en");
  const pages = headerSlides.map((slide, i) => ({
    n: i + 1,
    title: slide.querySelector("h1").textContent.trim(),
  }));
  const input = useRef(null),
    nav = useRef(null),
    toggle = useRef(null);
  function visit(n) {
    go(n);
    setPanel("");
    setQuery("");
    toggle.current.focus();
  }
  useEffect(() => {
    const changed = () => setActive(current);
    const shortcut = (e) => {
      if (document.querySelector("dialog[open]")) return;
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "g") {
        e.preventDefault();
        input.current.setCustomValidity("");
        setQuery("");
        setPanel("goto");
        requestAnimationFrame(() => {
          input.current?.focus();
          input.current?.select();
        });
      }
      if (e.key === "Escape" && nav.current.contains(document.activeElement)) {
        setPanel("");
        toggle.current.focus();
      }
    };
    const changedLanguage = (e) => setLanguageState(e.detail.language);
    const outside = (e) => {
      if (!nav.current.contains(e.target)) {
        setPanel("");
      }
    };
    document.addEventListener("slide-change", changed);
    document.addEventListener("language-change", changedLanguage);
    document.addEventListener("keydown", shortcut);
    document.addEventListener("pointerdown", outside);
    return () => {
      document.removeEventListener("slide-change", changed);
      document.removeEventListener("language-change", changedLanguage);
      document.removeEventListener("keydown", shortcut);
      document.removeEventListener("pointerdown", outside);
    };
  }, []);
  const results = (list, label) =>
    /* @__PURE__ */ React.createElement(
      "div",
      { className: "palette", "aria-label": label },
      /* @__PURE__ */ React.createElement(
        "div",
        { className: "paletteTitle" },
        label,
      ),
      list.map((p) =>
        /* @__PURE__ */ React.createElement(
          "button",
          {
            key: p.n,
            "aria-current": p.n === active ? "page" : void 0,
            onClick: () => visit(p.n),
          },
          /* @__PURE__ */ React.createElement(
            "span",
            null,
            String(p.n).padStart(2, "0"),
          ),
          p.title,
        ),
      ),
    );
  function action(fn) {
    setPanel("");
    fn();
  }
  return /* @__PURE__ */ React.createElement(
    "nav",
    {
      className: "deckbar" + (panel === "goto" ? " gotoOpen" : ""),
      ref: nav,
      "aria-label": language === "en" ? "Presentation navigation" : "Navegação da apresentação",
      onBlur: (e) => {
        if (!e.currentTarget.contains(e.relatedTarget)) {
          setPanel("");
        }
      },
    },
    /* @__PURE__ */ React.createElement(
      "div",
      { className: "navleft" },
      /* @__PURE__ */ React.createElement(
        "div",
        { className: "menuAnchor" },
        /* @__PURE__ */ React.createElement(
          "button",
          {
            className: "menuTrigger",
            ref: toggle,
            "aria-label": language === "en" ? "Slide menu" : "Menu de slides",
            "aria-expanded": panel === "menu",
            onClick: () => setPanel(panel === "menu" ? "" : "menu"),
          },
          /* @__PURE__ */ React.createElement(Icon, { name: "list" }),
        ),
        panel === "menu" &&
          results(pages, "Slides"),
      ),
      /* @__PURE__ */ React.createElement(
        "button",
        { onClick: () => action(() => index("code")) },
        language === "en" ? "Code index" : "Índice de código",
      ),
      /* @__PURE__ */ React.createElement(
        "button",
        { onClick: () => action(() => index("spark")) },
        language === "en" ? "Spark index" : "Índice do Spark",
      ),
    ),
    /* @__PURE__ */ React.createElement(
      "div",
      { className: "gotoAnchor" },
      /* @__PURE__ */ React.createElement(
        "label",
        { className: "gotoBox" },
        /* @__PURE__ */ React.createElement("input", {
          "aria-label":
            language === "en" ? "Go to slide number" : "Ir para o número do slide",
          placeholder: language === "en" ? "Slide number" : "Número do slide",
          inputMode: "numeric",
          ref: input,
          value: query,
          onChange: (e) => {
            e.currentTarget.setCustomValidity("");
            setQuery(e.target.value);
          },
          onKeyDown: (e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              const target = Number(query.trim());
              if (!Number.isInteger(target) || target < 1 || target > pages.length) {
                e.currentTarget.setCustomValidity(
                  language === "en"
                    ? `Enter a slide number from 1 to ${pages.length}.`
                    : `Digite um número de slide entre 1 e ${pages.length}.`,
                );
                e.currentTarget.reportValidity();
                return;
              }
              visit(target);
            }
          },
        }),
        /* @__PURE__ */ React.createElement("kbd", null, "Enter"),
      ),
      panel === "goto" &&
        /* @__PURE__ */ React.createElement(
          "div",
          { className: "palette", "aria-live": "polite" },
          language === "en"
            ? "Enter a slide number from 1 to " + pages.length + "."
            : "Digite um número de slide entre 1 e " + pages.length + ".",
        ),
    ),
    /* @__PURE__ */ React.createElement(
      "div",
      { className: "navright" },
      /* @__PURE__ */ React.createElement(
        "button",
        {
          className: "languageToggle",
          "aria-label":
            language === "en" ? "Switch to Portuguese" : "Mudar para inglês",
          "aria-pressed": language === "pt",
          onClick: () => setLanguage(language === "en" ? "pt" : "en"),
        },
        language.toUpperCase(),
      ),
      /* @__PURE__ */ React.createElement(
        "div",
        { className: "pager" },
        /* @__PURE__ */ React.createElement(
          "button",
          {
            disabled: active === 1,
            "aria-label": "Previous slide",
            onClick: () => go(active - 1),
          },
          /* @__PURE__ */ React.createElement(Icon, { name: "chevron-left" }),
        ),
        /* @__PURE__ */ React.createElement(
          "output",
          null,
          String(active).padStart(2, "0"),
          " ",
          /* @__PURE__ */ React.createElement("span", null, "/ " + pages.length),
        ),
        /* @__PURE__ */ React.createElement(
          "button",
          {
            disabled: active === pages.length,
            "aria-label": "Next slide",
            onClick: () => go(active + 1),
          },
          /* @__PURE__ */ React.createElement(Icon, { name: "chevron-right" }),
        ),
      ),
    ),
  );
}
ReactDOM.createRoot(document.getElementById("navigation")).render(
  /* @__PURE__ */ React.createElement(Header, null),
);
