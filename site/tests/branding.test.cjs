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

test('the shared crates.io README keeps an absolute banner URL', () => {
  // citadel/Cargo.toml packages the README from the parent directory.
  const url = 'https://raw.githubusercontent.com/yp3y5akh0v/citadel/HEAD/.github/banner.png';
  assert.ok(read('README.md').includes('src="' + url + '"'));
  assert.equal(size(read('.github/banner.png')), '1280x408');
});

test('the sharing image fits the GitHub repository preview', () => {
  const preview = asset('social-preview.png');
  assert.equal(size(preview), '1280x640');
  assert.ok(preview.length < 1_000_000, 'GitHub requires a preview under 1 MB');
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
  assert.ok(read('crates/citadel-studio/docs/memory.png').equals(asset('studio/memory.png')),
    'Refresh the Studio screenshot on the website');
});
