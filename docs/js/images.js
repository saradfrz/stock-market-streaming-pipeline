const imgDlg = document.getElementById("imagesDialog"),
  imgForm = document.getElementById("imgForm"),
  imageSelect = document.getElementById("imageSelect"),
  imageSelectLabel = document.getElementById("imageSelectLabel"),
  linkInput = document.getElementById("linkInput"),
  altInput = document.getElementById("altInput"),
  statusMsg = document.getElementById("imgStatus"),
  viewer = document.getElementById("mapDialog");
let images = {},
  defaults = {},
  selectedImages = [],
  viewerOwnsScreen = false,
  returnFocus = null,
  previousScroll = 0;

function enlarge(pic) {
  returnFocus = pic.closest(".content-image")?.querySelector(".expandImage");
  previousScroll = window.scrollY;
  const copy = pic.cloneNode(false);
  copy.removeAttribute("id");
  document.getElementById("mapZoom").replaceChildren(copy);
  document.getElementById("zoomTitle").textContent = pic.alt;
  viewer.showModal();
  document.getElementById("returnToSlide").focus();
  if (
    !document.fullscreenElement &&
    document.documentElement.requestFullscreen
  ) {
    document.documentElement
      .requestFullscreen()
      .then(() => {
        if (viewer.open) viewerOwnsScreen = true;
        else if (document.fullscreenElement)
          document.exitFullscreen().catch(() => {});
      })
      .catch(() => {});
  }
}

document.getElementById("returnToSlide").onclick = () => viewer.close();
viewer.addEventListener("close", () => {
  if (viewerOwnsScreen && document.fullscreenElement)
    document.exitFullscreen().catch(() => {});
  viewerOwnsScreen = false;
  returnFocus?.focus({ preventScroll: true });
  window.scrollTo(0, previousScroll);
});
document.addEventListener("fullscreenchange", () => {
  if (viewerOwnsScreen && !document.fullscreenElement && viewer.open)
    viewer.close();
});

function mountExpand(container, pic) {
  if (pic.dataset.expand === "false") return;
  let expand = container.querySelector(".expandImage");
  if (!expand) {
    expand = document.createElement("button");
    expand.type = "button";
    expand.className = "expandImage";
    expand.title = "View image full screen";
    expand.setAttribute("aria-label", "View image full screen");
    const icon = document.createElement("i");
    icon.className = "bi bi-arrows-fullscreen";
    icon.setAttribute("aria-hidden", "true");
    expand.append(icon);
    container.append(expand);
  }
  expand.onclick = () => enlarge(pic);
}

function applyImages() {
  const english = document.documentElement.lang === "en";
  document.querySelectorAll("img[data-image]").forEach((pic) => {
    const record = images[pic.dataset.image];
    if (!record || typeof record.src !== "string" || !record.src.trim())
      throw new Error(`Missing image source: ${pic.dataset.image}`);
    pic.src = english ? record.src_en || record.src : record.src;
    pic.alt = english ? record.alt_en || record.alt || "" : record.alt || "";
    const container = pic.closest(".content-image");
    if (container) mountExpand(container, pic);
  });
}
document.addEventListener("language-change", applyImages);

function selectedImage() {
  return selectedImages[Number(imageSelect.value)] || null;
}

function loadSelectedImage() {
  const pic = selectedImage();
  if (!pic) return;
  const record = images[pic.dataset.image];
  const english = document.documentElement.lang === "en";
  linkInput.value = english ? record.src_en || record.src : record.src;
  altInput.value = english ? record.alt_en || record.alt || "" : record.alt || "";
}

imageSelect.addEventListener("change", loadSelectedImage);

function openImageSettings() {
  const slide = slides[current - 1];
  selectedImages = [...slide.querySelectorAll("img[data-image]")];
  imageSelect.replaceChildren();
  selectedImages.forEach((pic, index) => {
    const option = document.createElement("option");
    option.value = index;
    option.textContent = pic.alt || pic.dataset.image;
    imageSelect.append(option);
  });
  imageSelectLabel.hidden = selectedImages.length < 2;
  imageSelect.disabled = selectedImages.length < 2;
  document.getElementById("imageTarget").textContent =
    "Slide " + current + " · " + slide.querySelector("h1").textContent.trim();
  statusMsg.textContent = "";
  imgForm.querySelector('[type="submit"]').disabled = !selectedImages.length;
  linkInput.disabled = !selectedImages.length;
  altInput.disabled = !selectedImages.length;
  if (selectedImages.length) {
    imageSelect.value = "0";
    loadSelectedImage();
  } else {
    linkInput.value = "";
    altInput.value = "";
    statusMsg.textContent =
      "Add an image with a data-image key to this slide before editing it.";
  }
  imgDlg.showModal();
}

imgForm.onsubmit = async (e) => {
  e.preventDefault();
  const pic = selectedImage();
  if (!pic) return;
  const key = pic.dataset.image;
  const path = linkInput.value.trim();
  if (!path) {
    images[key] = { ...defaults[key] };
    applyImages();
    statusMsg.textContent =
      "Default restored. Save images.json to keep this change.";
    return;
  }
  try {
    const url = new URL(path, document.baseURI);
    if (!["http:", "https:", "file:"].includes(url.protocol)) throw Error();
    const probe = new Image();
    await new Promise((resolve, reject) => {
      probe.onload = resolve;
      probe.onerror = reject;
      probe.src = path;
    });
    const english = document.documentElement.lang === "en";
    images[key] = english
      ? {
          ...images[key],
          src_en: path,
          alt_en: altInput.value.trim(),
        }
      : { ...images[key], src: path, alt: altInput.value.trim() };
    applyImages();
    statusMsg.textContent =
      "Image linked. Save images.json to keep this change.";
  } catch (error) {
    console.error("Could not load the selected image", error);
    statusMsg.textContent =
      "Could not load that image. Check the path relative to this HTML file or use a direct image URL.";
  }
};

document.getElementById("saveConfig").onclick = () => {
  const blob = new Blob([JSON.stringify(images, null, 2) + "\n"], {
    type: "application/json",
  });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = "images.json";
  a.click();
  setTimeout(() => URL.revokeObjectURL(url), 10000);
  statusMsg.textContent =
    "Replace images.json beside index.html with the downloaded file.";
};

async function loadImages() {
  try {
    let data = window.embeddedImages;
    const embeddedManifest = document.getElementById("embedded-images");
    if (!data && embeddedManifest)
      data = JSON.parse(embeddedManifest.textContent);
    if (!data) {
      const response = await fetch("./images.json", { cache: "no-cache" });
      if (!response.ok) throw new Error("HTTP " + response.status);
      data = await response.json();
    }
    if (!data || typeof data !== "object" || Array.isArray(data))
      throw new Error("Expected an object of image records in images.json.");
    images = data;
    defaults = JSON.parse(JSON.stringify(data));
    applyImages();
  } catch (error) {
    console.error("Could not load images.json", error);
    const notice = document.querySelector("#loadError");
    notice.hidden = false;
    notice.textContent =
      "Could not load images.json. Serve the extracted folder over localhost and check the JSON file.";
  }
}

loadImages();
