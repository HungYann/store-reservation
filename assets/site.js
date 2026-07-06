const revealObserver = new IntersectionObserver(
  (entries) => {
    entries.forEach((entry) => {
      if (entry.isIntersecting) {
        entry.target.classList.add("visible");
      }
    });
  },
  { threshold: 0.16 }
);

document.querySelectorAll(".reveal").forEach((element) => {
  revealObserver.observe(element);
});

document.querySelectorAll("[data-copy]").forEach((button) => {
  button.addEventListener("click", async () => {
    const target = document.querySelector(button.dataset.copy);
    if (!target) return;
    await navigator.clipboard.writeText(target.innerText.trim());
    const original = button.textContent;
    button.textContent = "Copied";
    setTimeout(() => {
      button.textContent = original;
    }, 1100);
  });
});

if (window.mermaid) {
  window.mermaid.initialize({
    startOnLoad: true,
    theme: "base",
    themeVariables: {
      primaryColor: "#fffaf0",
      primaryTextColor: "#16201c",
      primaryBorderColor: "#0f6f5c",
      lineColor: "#235a8f",
      secondaryColor: "#f4efe4",
      tertiaryColor: "#e5d7bd",
      fontFamily: "Aptos, Gill Sans, Trebuchet MS, sans-serif",
    },
  });
}
