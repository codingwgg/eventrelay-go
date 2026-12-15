"use strict";
const dialog = document.querySelector("#replay-dialog");
document.querySelector("[data-open-replay]")?.addEventListener("click", () => dialog.showModal());
document.querySelector("[data-close-replay]")?.addEventListener("click", () => dialog.close());
dialog?.querySelector("form").addEventListener("submit", () => {
  dialog.querySelector("button:not([type])").disabled = true;
});
