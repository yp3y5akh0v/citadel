(() => {
  const menu = document.querySelector('.menu');
  const nav = document.getElementById('nav');
  const flyout = nav.querySelector('details');
  const narrow = matchMedia('(max-width: 960px)');

  function closeMenu() {
    menu.setAttribute('aria-expanded', 'false');
    nav.classList.remove('is-open');
    flyout.open = false;
  }

  menu.hidden = false;
  menu.addEventListener('click', () => {
    if (nav.classList.contains('is-open')) return closeMenu();
    nav.classList.add('is-open');
    menu.setAttribute('aria-expanded', 'true');
  });
  narrow.addEventListener('change', closeMenu);
  document.addEventListener('keydown', event => {
    if (event.key !== 'Escape') return;
    if (flyout.open) {
      flyout.open = false;
      flyout.querySelector('summary').focus();
    } else if (nav.classList.contains('is-open')) {
      closeMenu();
      menu.focus();
    }
  });
  document.addEventListener('click', event => {
    if (!event.target.closest('.mast') || event.target.closest('.mast a')) closeMenu();
  });
  document.addEventListener('focusin', event => {
    if (!event.target.closest('.mast')) closeMenu();
    else if (!flyout.contains(event.target)) flyout.open = false;
  });

  const viewer = document.querySelector('.studio-viewer');
  if (viewer?.showModal) {
    for (const link of document.querySelectorAll('.studio-image')) {
      link.setAttribute('aria-haspopup', 'dialog');
      link.addEventListener('click', event => {
        if (event.ctrlKey || event.metaKey || event.altKey || event.shiftKey) return;
        event.preventDefault();
        viewer.querySelector('a').href = link.href;
        viewer.querySelector('figure').replaceChildren(link.querySelector('img').cloneNode());
        viewer.showModal();
      });
    }
    viewer.addEventListener('click', event => {
      if (event.target === viewer) viewer.close();
    });
  }

  for (const button of document.querySelectorAll('.copy')) {
    const code = button.closest('.source, .install, .inst').querySelector('code');
    button.hidden = false;
    let reset;
    button.addEventListener('click', async () => {
      let message;
      try {
        await navigator.clipboard.writeText(code.textContent);
        message = 'Copied';
      } catch {
        const range = document.createRange();
        range.selectNodeContents(code);
        const selection = getSelection();
        selection.removeAllRanges();
        selection.addRange(range);
        message = 'Selected. Copy manually';
      }
      button.dataset.status = message;
      button.setAttribute('aria-label', message);
      clearTimeout(reset);
      reset = setTimeout(() => {
        delete button.dataset.status;
        button.setAttribute('aria-label', 'Copy to clipboard');
      }, 2000);
    });
  }
})();
