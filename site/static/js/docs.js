(() => {
  const sections = [...document.querySelectorAll('.manual nav a[href^="#"]')].map(link => ({
    link,
    heading: document.getElementById(link.hash.slice(1)),
  }));
  let current;

  function activeSection() {
    const { scrollTop, clientHeight, scrollHeight } = document.documentElement;
    if (scrollTop + clientHeight >= scrollHeight - 1) {
      // On tall screens several headings can share the last scroll position.
      const target = sections.find(({ link }) => link.hash === location.hash);
      if (target && target.heading.getBoundingClientRect().top >= 0) return target;
      return sections.at(-1);
    }
    return sections.findLast(({ heading }) => heading.getBoundingClientRect().top <= 64);
  }

  function markSection() {
    const section = activeSection();
    if (section === current) return;
    current?.link.removeAttribute('aria-current');
    current = section;
    current?.link.setAttribute('aria-current', 'location');
  }

  window.addEventListener('scroll', markSection, { passive: true });
  window.addEventListener('resize', markSection);
  window.addEventListener('hashchange', markSection);
  markSection();
})();
