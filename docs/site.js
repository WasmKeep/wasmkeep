// A button under each moving picture: it stops it at its last state, and starts
// it again. Someone who asked for less motion sees that state from the start.
for (const picture of document.querySelectorAll("img.moving")) {
  if (matchMedia("(prefers-reduced-motion: reduce)").matches) break;
  const moving = picture.src;
  const button = document.createElement("button");
  button.type = "button";
  button.className = "motion";
  button.textContent = "Stop the animation";
  button.addEventListener("click", () => {
    const stop = picture.src === moving;
    picture.src = stop ? `${moving}#still` : moving;
    button.textContent = stop ? "Play the animation" : "Stop the animation";
  });
  (picture.closest("p") ?? picture).after(button);
}
