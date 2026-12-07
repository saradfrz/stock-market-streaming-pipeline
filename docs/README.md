# Market Pulse presentation

Clone the repository. From the folder containing index.html, run:

```powershell
python -m http.server 8000 --bind 127.0.0.1
```

Open http://127.0.0.1:8000/. The local server lets the browser load images.json. React is included in vendor/.

## Publishing

GitHub Pages can host the full presentation as a static site. Publish the repository
with its existing folder structure so the page can load its CSS, scripts, and images.
For a portfolio repository where you want to add just one file, use
`stock-market-streaming.html`; it contains the presentation code and artwork inline.

The presentation opens in English. Use the **EN / PT** button to switch languages.
Press **Ctrl+G**, enter a slide number, and press **Enter** to jump to it.

## Editing

- index.html holds the slides and reference dialogs.
- css/styles.css controls layout, cover typography and the image viewer.
- js/deck.js controls navigation and the native event-time sliding-window example.
- js/header.js renders the React toolbar.
- For manually maintained copy, pair `<span class="copy-pt">...</span>` with `<span class="copy-en">...</span>` in the slide HTML. The language toggle shows the matching span; `js/language.js` leaves these pairs unchanged. Other slides still use `js/translations.js`.
- js/images.js loads language-specific images by their `data-image` keys and manages full screen.
- stock-market-streaming.html is a single-file copy for sharing or portfolio hosting.
- images.json maps image keys to their source and description. Paths are relative to index.html.
- Localized artwork uses `src`/`alt` for Portuguese and optional `src_en`/`alt_en` for English.
  Keep the language-specific files in `assets/PT/` and `assets/EN/`.
- To add an image, place it in the appropriate slide in index.html and give the `<img>` a unique `data-image` key inside a `.content-image` figure. Add the same key to images.json with `src` and `alt` values. For example:

  ```html
  <figure class="content-image">
    <img data-image="pod-layout" alt="" />
  </figure>
  ```

  ```json
  {
    "pod-layout": {
      "src": "assets/pod.png",
      "alt": "Session pod layout"
    }
  }
  ```

  Content images get a full-screen button automatically. Add `data-expand="false"`
  to an image, such as a decorative image, to omit the button. Reload after editing.

## Pipeline revision / Revisão do pipeline

This 57-slide onboarding deck reflects `Market_Pulse_Structured_Streaming.zip`.
Esta apresentação de 57 slides corresponde ao código revisado `Market_Pulse_Structured_Streaming.zip`.

- The live path keeps Bronze, Silver, and Gold Structured Streaming queries active concurrently with one-second processing-time triggers and persistent checkpoints. Gold uses complete mode with 60-second event-time windows and a 15-second slide; no watermark is configured. Spark micro-batches are continuous streaming triggers, not finite `availableNow` drains.
- A Gold row represents `(symbol, window_start, window_end)`. The active Delta path is `data/<SYMBOL>/gold_streaming`; checkpoint `checkpoints/<SYMBOL>/gold_streaming`.
- Optional finite maintenance workflows can export CSV snapshots in `exports/<SYMBOL>/datamarts/gold-time-windows/source-gold-version=<N>.csv`. This export is not part of the live streaming path.
- The three BI charts (OHLC, volume, and VWAP) read Gold via DuckDB. Silver supplies the trades table. The previous row-based explorer and minute-bar calculations are no longer part of the implementation.
- For an existing environment, preserve the original Terraform state, run `python main.py deploy`, then a session or `python main.py maintenance gold`. The old Azure data is not deleted automatically.
- `python main.py live` runs continuously until stopped with Ctrl+C. The dashboard checks for committed updates once per second; visible latency also depends on processing and Delta commits. Historical replay and maintenance remain separate finite tools.

The PT/EN assets keep their original filenames. `stock-market-streaming.html` is rebuilt with all images, CSS and JavaScript embedded. Open the full package with the local server command above, or open the standalone file directly. The presentation documents the implementation; it does not certify an AKS deployment.
