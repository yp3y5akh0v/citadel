(() => {
  const choices = [...document.querySelectorAll('.choices a')];
  const heading = document.getElementById('examples-heading');

  function select(active) {
    for (const link of choices) {
      const panel = document.getElementById(link.hash.slice(1));
      link.setAttribute('aria-controls', panel.id);
      if (link === active) link.setAttribute('aria-current', 'true');
      else link.removeAttribute('aria-current');
      panel.hidden = link !== active;
    }
  }

  function followHash() {
    const active = choices.find(link => link.hash === location.hash);
    select(active || choices[0]);
    if (active) heading.scrollIntoView();
  }

  // Direct links show the whole example. Switching examples in place keeps
  // the reader's scroll position and leaves the browser Back button useful.
  window.addEventListener('hashchange', followHash);
  followHash();
  for (const link of choices) {
    link.addEventListener('click', event => {
      if (event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return;
      event.preventDefault();
      if (!choices.some(choice => choice.hash === location.hash)) {
        history.pushState(null, '', link.hash);
      } else {
        history.replaceState(null, '', link.hash);
      }
      select(link);
    });
  }
})();
