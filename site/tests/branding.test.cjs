const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { test } = require('node:test');

const root = join(__dirname, '../..');
const read = path => readFileSync(join(root, path));
const asset = name => read('site/static/' + name);

function size(png) {
  assert.equal(png.toString('hex', 0, 8), '89504e470d0a1a0a');
  assert.equal(png.toString('ascii', 12, 16), 'IHDR');
  return png.readUInt32BE(16) + 'x' + png.readUInt32BE(20);
}

function description(path) {
  const summary = read(path).toString().match(/^description\s*=\s*"([^"]+)"/m)?.[1];
  assert.ok(summary, path + ' needs a description');
  return summary;
}

test('the shared crates.io README uses the site tagline and an absolute banner URL', () => {
  // citadel/Cargo.toml packages the README from the parent directory.
  const url = 'https://raw.githubusercontent.com/yp3y5akh0v/citadel/HEAD/.github/banner.png';
  const config = read('site/config.toml').toString();
  const tagline = config.match(/^tagline = "([^"]+)"/m)?.[1];
  assert.ok(tagline, 'site/config.toml defines the Citadel tagline');
  const readme = read('README.md').toString();
  const banner = readme.match(/<img\b[^>]+>/)?.[0];
  assert.ok(banner?.includes('src="' + url + '"'));
  assert.ok(banner.includes('alt="Citadel — ' + tagline + '"'));
  assert.equal(size(read('.github/banner.png')), '1280x408');
  const intro = readme.split(/^# Citadel\s*$/m)[1]?.trim().replace(/\s+/g, ' ');
  assert.ok(intro?.startsWith(description('site/config.toml')),
    'Keep the README and site introductions in sync');
});

test('the Python and MCP listings match their Rust packages', () => {
  assert.equal(description('pyproject.toml'), description('crates/citadel-python/Cargo.toml'));
  const mcp = description('crates/citadel-mcp/Cargo.toml');
  assert.equal(description('packaging/citadeldb-mcp/pyproject.toml'), mcp);
  assert.equal(JSON.parse(read('server.json')).description, mcp);
});

test('the documentation index uses the site description and existing release guides', () => {
  const index = asset('llms.txt').toString().replaceAll('\r\n', '\n');
  assert.ok(index.startsWith('# Citadel\n\n> ' + description('site/config.toml') + '\n'));
  const stable = 'https://raw.githubusercontent.com/yp3y5akh0v/citadel/stable/';
  const links = [...index.matchAll(/^- \[[^\]]+\]\(([^)]+)\)/gm)].map(match => match[1]);
  assert.equal(new Set(links).size, links.length);
  assert.ok(links.includes(stable + 'README.md'));
  for (const url of links) {
    if (url.startsWith('https://citadeldb.dev/')) continue;
    assert.ok(url.startsWith(stable), url);
    assert.ok(read(url.slice(stable.length)).length, url);
  }
});

test('Studio installers use the same summary as the About screen', () => {
  const studio = description('crates/citadel-studio/Cargo.toml');
  const desktop = read('packaging/linux/dev.citadeldb.studio.desktop').toString();
  assert.equal(desktop.match(/^Comment=(.+)$/m)?.[1], studio);
  assert.ok(read('packaging/linux/build-appimage.sh').includes('<summary>' + studio + '</summary>'));
  assert.ok(read('packaging/windows/studio.wxs').includes('Description="' + studio + '"'));
});

test('the shared image fits GitHub and WhatsApp link previews', () => {
  const preview = asset('social-preview.png');
  assert.equal(size(preview), '1280x640');
  // WhatsApp has a tighter size limit than GitHub for the same file.
  assert.ok(preview.length < 600_000, 'Keep the shared image under 600 KB');
});

test('the icon files match their advertised sizes', () => {
  assert.equal(size(read('.github/logo-400.png')), '400x400');
  assert.equal(size(asset('logo.png')), '128x128');
  assert.equal(size(asset('apple-touch-icon.png')), '180x180');
  for (const side of [16, 32]) {
    const dimensions = side + 'x' + side;
    assert.equal(size(asset('favicon-' + dimensions + '.png')), dimensions);
  }
  const { icons } = JSON.parse(asset('site.webmanifest'));
  assert.deepEqual(icons.map(icon => icon.sizes).sort(), ['192x192', '512x512']);
  for (const icon of icons) assert.equal(size(asset(icon.src)), icon.sizes, icon.src);
});

test('plugin and Studio images stay in sync with the website', () => {
  assert.ok(read('plugin/.claude-plugin/icon.png').equals(asset('android-chrome-512x512.png')),
    'Refresh the plugin listing icon from the 512px website icon');
  assert.ok(read('crates/citadel-studio/assets/icon.svg').equals(asset('studio/icon.svg')),
    'Refresh the Studio icon on the website');
  for (const name of ['memory', 'vector', 'live-query']) {
    const screenshot = asset(`studio/${name}.png`);
    assert.ok(read(`crates/citadel-studio/docs/${name}.png`).equals(screenshot),
      `Refresh the Studio ${name} screenshot on the website`);
    assert.equal(size(screenshot), '1600x1000');
  }
});
