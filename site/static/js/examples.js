(() => {
  function setup(group) {
    const choices = [...group.querySelectorAll('nav a')];
    const target = group.querySelector('.sec-head') || group;
    const current = () => choices.find(link => link.hash === location.hash);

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
      const active = current();
      if (active) {
        select(active);
        target.scrollIntoView();
      }
    }

    // Keep the two sections independent. Switching in place preserves the
    // reading position, while direct links show the section's heading.
    select(choices[0]);
    window.addEventListener('hashchange', followHash);
    followHash();
    for (const link of choices) {
      link.addEventListener('click', event => {
        if (event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return;
        event.preventDefault();
        if (current()) history.replaceState(null, '', link.hash);
        else history.pushState(null, '', link.hash);
        select(link);
      });
    }
  }

  for (const group of document.querySelectorAll('[data-examples]')) setup(group);
})();
