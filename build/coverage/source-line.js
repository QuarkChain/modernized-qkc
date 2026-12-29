(() => {
  const files = document.getElementById('files');
  if (files && Object.keys(sourcePages).length > 1) {
    const group = document.createElement('select');
    group.setAttribute('aria-label', 'Test group');
    for (const [name, page] of Object.entries(sourcePages)) {
      group.add(new Option(name, page, false, location.pathname.endsWith('/' + page)));
    }
    group.addEventListener('change', () => {
      location.href = group.value + location.search + location.hash;
    });
    files.before(group, ' ');
  }

  // go tool cover selects the file from the hash. If a method was requested,
  // locate its declaration across the syntax spans in that file's source view.
  const at = new URLSearchParams(location.search).get('at') || '';
  const match = /^(file\d+)-L([1-9]\d*)$/.exec(at);
  if (!match || location.hash !== '#' + match[1]) return;
  const source = document.getElementById(match[1]);
  if (!source) return;

  let remaining = Number(match[2]) - 1;
  const walker = document.createTreeWalker(source, NodeFilter.SHOW_TEXT);
  for (let node = walker.nextNode(); node; node = walker.nextNode()) {
    const lines = node.data.split('\n');
    if (remaining >= lines.length) {
      remaining -= lines.length - 1;
      continue;
    }
    const offset = lines.slice(0, remaining).reduce((sum, line) => sum + line.length + 1, 0);
    const range = document.createRange();
    range.setStart(node, offset);
    range.collapse(true);
    const marker = document.createElement('mark');
    marker.textContent = 'L' + match[2] + ' ';
    range.insertNode(marker);
    requestAnimationFrame(() => marker.scrollIntoView({block: 'center'}));
    break;
  }
})();
