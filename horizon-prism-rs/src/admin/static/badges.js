// The Verification page's badge designer (badge design v1 §5). It takes
// over the badges' box (`verification.badges`, a JSON array): a list in
// order with up and down, an editor, a dark-theme fold and a live preview,
// drawn as inline SVG from the shape paths Prism hands it (the same ones
// Horizon draws with). Every change is written back into the box, so the
// page's own Save changes saves it; with this script off, the box takes
// the JSON as it is.
//
// It builds every element itself (no markup parsed), sets no style
// attribute, and sends one request of its own: an image upload.
(function () {
  'use strict';

  var NS = 'http://www.w3.org/2000/svg';
  var DEFAULT = 'verified';
  var MAX_UPLOAD = 1024 * 1024;
  var cfg = document.getElementById('badge-designer');
  if (!cfg) return;
  var info;
  try {
    info = JSON.parse(cfg.getAttribute('data-shapes'));
  } catch (e) {
    return;
  }
  var SHAPES = info.shapes;
  var NAMES = Object.keys(SHAPES);
  var MARK = info.markCheck;
  var MARK_SCALE = info.markScale;
  var uid = 0;

  function el(name, attrs, kids) {
    var e = document.createElement(name);
    Object.keys(attrs || {}).forEach(function (k) {
      if (attrs[k] === true) e.setAttribute(k, '');
      else if (attrs[k] !== false && attrs[k] !== null && attrs[k] !== undefined) e.setAttribute(k, String(attrs[k]));
    });
    (kids || []).forEach(function (c) { e.appendChild(typeof c === 'string' ? document.createTextNode(c) : c); });
    return e;
  }

  function svgEl(name, attrs) {
    var e = document.createElementNS(NS, name);
    Object.keys(attrs).forEach(function (k) { e.setAttribute(k, String(attrs[k])); });
    return e;
  }

  function copy(v) {
    return v === undefined ? undefined : JSON.parse(JSON.stringify(v));
  }

  function pathOf(url) {
    try {
      return new URL(url).pathname;
    } catch (e) {
      return url;
    }
  }

  function fillColor(fill) {
    if (!fill) return '#1D9BF0';
    return fill.kind === 'gradient' ? fill.from : fill.color;
  }

  // The design drawn in a theme: the dark overrides over the light.
  function themed(design, dark) {
    var d = { shape: design.shape, fill: design.fill, mark: design.mark, outline: design.outline, image: design.image };
    if (dark && design.dark) {
      ['fill', 'mark', 'outline', 'image'].forEach(function (k) {
        if (design.dark[k]) d[k] = design.dark[k];
      });
    }
    return d;
  }

  function paint(svg, fill) {
    if (!fill || fill.kind !== 'gradient') return fillColor(fill);
    var id = 'badge-gradient-' + (++uid);
    var a = ((fill.angle || 0) * Math.PI) / 180;
    var c = Math.cos(a) / 2;
    var s = Math.sin(a) / 2;
    var g = svgEl('linearGradient', { id: id, x1: 0.5 - c, y1: 0.5 - s, x2: 0.5 + c, y2: 0.5 + s });
    g.appendChild(svgEl('stop', { offset: 0, 'stop-color': fill.from }));
    g.appendChild(svgEl('stop', { offset: 1, 'stop-color': fill.to }));
    var defs = svgEl('defs', {});
    defs.appendChild(g);
    svg.appendChild(defs);
    return 'url(#' + id + ')';
  }

  // The badge as an SVG of `size` px: the shape filled (scaled in to
  // leave its outline room), the outline stroked, the mark centred at
  // MARK_SCALE of the box.
  function badgeSvg(design, dark, size) {
    var svg = svgEl('svg', { viewBox: info.viewBox, width: size, height: size, 'aria-hidden': 'true', focusable: 'false', class: 'badge-svg' });
    var d = themed(design, dark);
    if (d.shape === 'image') {
      if (d.image) svg.appendChild(svgEl('image', { href: pathOf(d.image), x: 0, y: 0, width: 24, height: 24, preserveAspectRatio: 'xMidYMid meet' }));
      else svg.appendChild(svgEl('circle', { cx: 12, cy: 12, r: 10, fill: 'none', stroke: '#94a3b8', 'stroke-width': 1.5, 'stroke-dasharray': '3 2' }));
      return svg;
    }
    var shape = svgEl('path', { d: SHAPES[d.shape] || SHAPES.check, fill: paint(svg, d.fill) });
    if (d.outline) {
      // Half px at 16 px: a 24-unit box is 1.5 units a px.
      var w = d.outline.width * 0.75;
      var k = (24 - w) / 24;
      shape.setAttribute('transform', 'translate(12 12) scale(' + k + ') translate(-12 -12)');
      shape.setAttribute('stroke', d.outline.color);
      shape.setAttribute('stroke-width', String(w / k));
      shape.setAttribute('stroke-linejoin', 'round');
    }
    svg.appendChild(shape);
    if (d.mark) {
      var g = svgEl('g', { transform: 'translate(12 12) scale(' + MARK_SCALE + ') translate(-12 -12)' });
      if (d.mark.kind === 'check') {
        g.appendChild(svgEl('path', { d: MARK, fill: d.mark.color }));
      } else {
        var text = d.mark.value || '';
        var t = svgEl('text', {
          x: 12, y: 12, 'text-anchor': 'middle', 'dominant-baseline': 'central',
          'font-size': Array.from(text).length > 1 ? 15 : 20, 'font-weight': 700, 'font-family': 'system-ui, sans-serif', fill: d.mark.color,
        });
        t.textContent = text;
        g.appendChild(t);
      }
      svg.appendChild(g);
    }
    return svg;
  }

  // A one-line badge not designed yet is drawn as its colour's check.
  function designOf(b) {
    return b.design || { shape: b.id === DEFAULT ? 'seal' : 'check', fill: { kind: 'solid', color: b.color || '#1D9BF0' } };
  }

  function Designer(box) {
    this.box = box;
    this.form = box.form;
    this.root = el('div', { class: 'badge-designer' });
    this.note = el('p', { class: 'muted', role: 'status' });
    this.editing = -1;
    this.known = {};
    box.parentNode.insertBefore(this.root, box.nextSibling);
    var label = this.form ? this.form.querySelector('label[for="' + box.id + '"]') : null;
    if (label) label.hidden = true;
    this.load();
  }

  Designer.prototype.load = function () {
    var list;
    try {
      list = JSON.parse(this.box.value.trim() || '[]');
      if (!Array.isArray(list)) throw new Error('not a list');
    } catch (e) {
      this.box.hidden = false;
      this.root.replaceChildren(el('p', { class: 'banner bad' }, ['The badges below could not be read as JSON (' + e.message + '); fix them there, or reload the page.']));
      return false;
    }
    var self = this;
    list.forEach(function (b) { self.known[b.id] = true; });
    if (!list.some(function (b) { return b.id === DEFAULT; })) {
      list.unshift({ id: DEFAULT, name: 'Verified', description: "Verified by this community's trusted verifiers.", color: '#1D9BF0', order: 0,
        design: { shape: 'seal', fill: { kind: 'solid', color: '#1D9BF0' }, mark: { kind: 'check', color: '#FFFFFF' } } });
    }
    var first = list.filter(function (b) { return b.id === DEFAULT; });
    var rest = list.filter(function (b) { return b.id !== DEFAULT; }).map(function (b, i) { return [b, i]; });
    rest.sort(function (a, b) { return (a[0].order || 0) - (b[0].order || 0) || a[1] - b[1]; });
    this.list = first.concat(rest.map(function (x) { return x[0]; }));
    this.box.hidden = true;
    this.render();
    return true;
  };

  // The list into the box, each badge's place its order and its colour
  // its fill's.
  Designer.prototype.write = function () {
    this.list.forEach(function (b, i) {
      b.order = i;
      if (b.design) b.color = fillColor(b.design.fill);
    });
    this.box.value = JSON.stringify(this.list, null, 2);
  };

  // A change: written, then the previews drawn again; `whole` draws the
  // editor again too, keeping the focus where it was.
  Designer.prototype.changed = function (whole) {
    this.write();
    if (whole) {
      this.render();
    } else {
      this.drawList();
      this.drawPreviews();
    }
  };

  Designer.prototype.render = function () {
    var active = document.activeElement;
    var focusId = active && this.root.contains(active) ? active.id : null;
    var self = this;
    this.listEl = el('ul', { class: 'badge-list' });
    var add = el('button', { type: 'button', class: 'secondary' }, ['Add a badge']);
    add.addEventListener('click', function () {
      var n = self.list.length;
      while (self.list.some(function (b) { return b.id === 'badge-' + n; })) n++;
      self.list.push({ id: 'badge-' + n, name: 'New badge', description: '', color: '#7C3AED', order: n,
        design: { shape: 'shield', fill: { kind: 'solid', color: '#7C3AED' }, mark: { kind: 'check', color: '#FFFFFF' } } });
      self.editing = self.list.length - 1;
      self.changed(true);
    });
    var json = el('button', { type: 'button', class: 'secondary' }, ['Edit as JSON']);
    json.addEventListener('click', function () {
      self.box.hidden = false;
      self.root.replaceChildren(el('div', { class: 'row' }, [self.backButton()]));
      self.box.focus();
    });
    this.editorEl = el('div', { class: 'badge-editor-slot' });
    this.root.replaceChildren(this.listEl, el('div', { class: 'row' }, [add, json]), this.editorEl, this.note);
    this.drawList();
    this.drawEditor();
    if (focusId && document.getElementById(focusId)) document.getElementById(focusId).focus({ preventScroll: true });
  };

  Designer.prototype.backButton = function () {
    var self = this;
    var back = el('button', { type: 'button', class: 'secondary' }, ['Back to the designer']);
    back.addEventListener('click', function () {
      self.known = {};
      self.editing = -1;
      self.load();
    });
    return back;
  };

  Designer.prototype.move = function (i, by) {
    var j = i + by;
    if (i < 1 || j < 1 || j >= this.list.length) return;
    var b = this.list.splice(i, 1)[0];
    this.list.splice(j, 0, b);
    if (this.editing === i) this.editing = j;
    else if (this.editing === j) this.editing = i;
    this.changed(true);
  };

  Designer.prototype.drawList = function () {
    var self = this;
    var rows = this.list.map(function (b, i) {
      var button = function (text, label, on, disabled) {
        var x = el('button', { type: 'button', class: 'secondary', 'aria-label': label, disabled: disabled }, [text]);
        x.addEventListener('click', on);
        return x;
      };
      var isDefault = b.id === DEFAULT;
      var actions = el('span', { class: 'badge-actions' });
      if (!isDefault) {
        actions.appendChild(button('Up', 'Move ' + b.name + ' up', function () { self.move(i, -1); }, i <= 1));
        actions.appendChild(button('Down', 'Move ' + b.name + ' down', function () { self.move(i, 1); }, i >= self.list.length - 1));
      }
      actions.appendChild(button(self.editing === i ? 'Close' : 'Edit', (self.editing === i ? 'Close ' : 'Edit ') + b.name, function () {
        self.editing = self.editing === i ? -1 : i;
        self.render();
      }, false));
      if (!isDefault) {
        actions.appendChild(button('Delete', 'Delete ' + b.name, function () {
          if (!window.confirm('Delete the badge ' + b.name + '? Records naming it will show no badge.')) return;
          self.list.splice(i, 1);
          if (self.editing === i) self.editing = -1;
          else if (self.editing > i) self.editing--;
          self.changed(true);
        }, false));
      }
      var label = el('span', { class: 'badge-label' }, [el('strong', {}, [b.name || b.id]), ' ', el('span', { class: 'muted' }, [b.id + (isDefault ? ' · default' : '')])]);
      var thumb = el('span', { class: 'badge-thumb' });
      thumb.appendChild(badgeSvg(designOf(b), false, 24));
      return el('li', { class: 'badge-row' + (self.editing === i ? ' editing' : '') }, [thumb, label, actions]);
    });
    this.listEl.replaceChildren.apply(this.listEl, rows);
  };

  // One labelled field.
  function field(id, text, input, hint) {
    input.id = id;
    var kids = [el('label', { for: id }, [text]), input];
    if (hint) kids.push(el('span', { class: 'muted' }, [hint]));
    return el('div', { class: 'badge-field' }, kids);
  }

  function select(options, value) {
    var s = el('select', {});
    options.forEach(function (o) {
      s.appendChild(el('option', { value: o[0], selected: o[0] === value }, [o[1]]));
    });
    return s;
  }

  Designer.prototype.drawEditor = function () {
    var self = this;
    this.previews = null;
    this.shapeButtons = [];
    var b = this.list[this.editing];
    if (!b) {
      this.editorEl.replaceChildren();
      return;
    }
    var pending = !b.design && b.icon;
    if (!b.design) b.design = designOf(b);
    var d = b.design;
    var p = 'badge-' + this.editing + '-';
    var parts = [el('h3', {}, ['Edit ' + (b.name || b.id)])];
    if (pending) parts.push(el('p', { class: 'banner' }, ['This badge\'s old icon (' + b.icon + ') is still being fetched. Saving a design now replaces it.']));

    var name = el('input', { type: 'text', value: b.name, maxlength: 64 });
    name.addEventListener('input', function () { b.name = name.value; self.changed(false); });
    var id = el('input', { type: 'text', value: b.id, maxlength: 64, spellcheck: 'false', readonly: this.known[b.id] === true || b.id === DEFAULT });
    id.addEventListener('input', function () { b.id = id.value.trim(); self.changed(false); });
    var desc = el('textarea', { rows: 2, maxlength: 300 }, [b.description || '']);
    desc.addEventListener('input', function () { b.description = desc.value; self.changed(false); });
    parts.push(field(p + 'name', 'Name', name));
    parts.push(field(p + 'id', 'Id', id, this.known[b.id] || b.id === DEFAULT ? 'Fixed once saved.' : 'No spaces, |, , or =; fixed once saved.'));
    parts.push(field(p + 'desc', 'Description', desc));

    var shapes = el('div', { class: 'badge-shapes', role: 'group', 'aria-label': 'Shape' });
    NAMES.forEach(function (s) {
      var x = el('button', { type: 'button', class: 'secondary badge-shape', 'aria-pressed': d.shape === s ? 'true' : 'false', id: p + 'shape-' + s });
      x.appendChild(el('span', { class: 'badge-thumb' }));
      x.appendChild(document.createTextNode(s.charAt(0).toUpperCase() + s.slice(1)));
      x.addEventListener('click', function () {
        d.shape = s;
        if (s !== 'image') {
          delete d.image;
          if (d.dark) delete d.dark.image;
        }
        self.changed(true);
      });
      self.shapeButtons.push([x, s]);
      shapes.appendChild(x);
    });
    parts.push(el('h4', {}, ['Shape']), shapes);
    parts.push(el('h4', {}, ['Look']));
    parts = parts.concat(this.look(d, d, p + 'light-', false));

    var fold = el('details', { class: 'badge-dark', id: p + 'dark', open: !!d.dark });
    fold.appendChild(el('summary', {}, ['Dark theme differs']));
    var on = el('input', { type: 'checkbox', checked: !!d.dark });
    on.addEventListener('change', function () {
      if (on.checked) d.dark = {};
      else delete d.dark;
      self.changed(true);
    });
    fold.appendChild(el('div', { class: 'badge-check' }, [on, el('label', { for: p + 'dark-on' }, ['Use a different look in the dark theme'])]));
    on.id = p + 'dark-on';
    if (d.dark) this.look(d, d.dark, p + 'dark-', true).forEach(function (x) { fold.appendChild(x); });
    parts.push(fold);

    this.previews = el('div', { class: 'badge-preview', 'aria-label': 'Preview' });
    parts.push(el('h4', {}, ['Preview']), this.previews);
    var done = el('button', { type: 'button' }, ['Done']);
    done.addEventListener('click', function () { self.editing = -1; self.render(); });
    parts.push(el('p', { class: 'muted' }, ['Changes are kept in the form; press Save changes below to save them.']), el('div', { class: 'row' }, [done]));
    this.editorEl.replaceChildren(el('div', { class: 'badge-editor card' }, parts));
    this.drawPreviews();
  };

  // The fill, mark, outline and image fields of `t`: the design itself,
  // or its dark overrides (where "Same as light" leaves one out).
  Designer.prototype.look = function (d, t, p, dark) {
    var self = this;
    var out = [];
    var image = d.shape === 'image';
    // Fill.
    var fill = t.fill;
    var kind = select((dark ? [['', 'Same as light']] : []).concat([['solid', 'One colour'], ['gradient', 'Gradient']]), fill ? fill.kind : '');
    kind.addEventListener('change', function () {
      var c = fillColor(t.fill || d.fill);
      if (kind.value === '') delete t.fill;
      else if (kind.value === 'solid') t.fill = { kind: 'solid', color: c };
      else t.fill = { kind: 'gradient', from: c, to: '#FFFFFF', angle: 90 };
      self.changed(true);
    });
    out.push(field(p + 'fill', image ? 'Colour (for apps that draw no image)' : 'Fill', kind));
    var color = function (id, text, get, set) {
      var c = el('input', { type: 'color', value: get() });
      c.addEventListener('input', function () { set(c.value.toUpperCase()); self.changed(false); });
      return field(id, text, c);
    };
    if (fill && fill.kind === 'solid') out.push(color(p + 'fill-color', 'Colour', function () { return fill.color; }, function (v) { fill.color = v; }));
    if (fill && fill.kind === 'gradient') {
      out.push(color(p + 'fill-from', 'From', function () { return fill.from; }, function (v) { fill.from = v; }));
      out.push(color(p + 'fill-to', 'To', function () { return fill.to; }, function (v) { fill.to = v; }));
      var angle = el('input', { type: 'number', min: 0, max: 359, step: 1, value: fill.angle });
      angle.addEventListener('input', function () {
        var n = parseInt(angle.value, 10);
        if (n >= 0 && n <= 359) { fill.angle = n; self.changed(false); }
      });
      out.push(field(p + 'fill-angle', 'Angle (degrees, 0 is left to right)', angle));
    }
    if (image) {
      var file = el('input', { type: 'file', accept: 'image/png,image/webp,image/svg+xml,.svg' });
      var status = el('span', { class: 'muted', role: 'status' }, [t.image ? 'An image is set.' : dark ? 'Same image as light.' : 'No image yet.']);
      file.addEventListener('change', function () {
        if (file.files && file.files[0]) self.upload(file.files[0], t, status);
      });
      var f = field(p + 'image', dark ? 'Dark theme image (PNG, WebP or SVG, at most 1 MiB)' : 'Image (PNG, WebP or SVG, at most 1 MiB)', file);
      f.appendChild(status);
      if (dark && t.image) {
        var same = el('button', { type: 'button', class: 'secondary' }, ['Use the light image']);
        same.addEventListener('click', function () { delete t.image; self.changed(true); });
        f.appendChild(same);
      }
      out.push(f);
      return out;
    }
    // Mark.
    var mark = t.mark;
    var mk = select([[dark ? '' : 'none', dark ? 'Same as light' : 'None'], ['check', 'Check'], ['glyph', 'Emoji or character'], ['text', 'Text (1 or 2 characters)']], mark ? mark.kind : dark ? '' : 'none');
    mk.addEventListener('change', function () {
      var c = (t.mark || d.mark || {}).color || '#FFFFFF';
      if (mk.value === '' || mk.value === 'none') delete t.mark;
      else if (mk.value === 'check') t.mark = { kind: 'check', color: c };
      else t.mark = { kind: mk.value, value: mk.value === 'glyph' ? '★' : 'A', color: c };
      self.changed(true);
    });
    out.push(field(p + 'mark', 'Mark', mk));
    if (mark && mark.kind !== 'check') {
      var v = el('input', { type: 'text', value: mark.value || '', maxlength: mark.kind === 'text' ? 2 : 16, spellcheck: 'false' });
      v.addEventListener('input', function () { mark.value = v.value.trim(); self.changed(false); });
      out.push(field(p + 'mark-value', mark.kind === 'text' ? 'Text' : 'Emoji or character', v));
    }
    if (mark) out.push(color(p + 'mark-color', 'Mark colour', function () { return mark.color; }, function (x) { mark.color = x; }));
    // Outline.
    var line = t.outline;
    var ok = select([[dark ? '' : 'none', dark ? 'Same as light' : 'None'], ['on', 'Outline']], line ? 'on' : dark ? '' : 'none');
    ok.addEventListener('change', function () {
      if (ok.value === 'on') t.outline = copy(d.outline) || { color: '#FFFFFF', width: 2 };
      else delete t.outline;
      self.changed(true);
    });
    out.push(field(p + 'outline', 'Outline', ok));
    if (line) {
      out.push(color(p + 'outline-color', 'Outline colour', function () { return line.color; }, function (x) { line.color = x; }));
      var w = el('input', { type: 'number', min: 0.5, max: 4, step: 0.5, value: line.width / 2 });
      w.addEventListener('input', function () {
        var n = parseFloat(w.value);
        if (n >= 0.5 && n <= 4) { line.width = Math.round(n * 2); self.changed(false); }
      });
      out.push(field(p + 'outline-width', 'Outline width (px at 16 px)', w));
    }
    return out;
  };

  Designer.prototype.drawPreviews = function () {
    var b = this.list[this.editing];
    if (!b || !this.previews) return;
    var d = designOf(b);
    this.shapeButtons.forEach(function (x) {
      var look = copy(d);
      look.shape = x[1];
      x[0].firstChild.replaceChildren(badgeSvg(look, false, 20));
    });
    var tiles = [[false, 16], [false, 48], [true, 16], [true, 48]].map(function (t) {
      return el('div', { class: 'badge-tile ' + (t[0] ? 'on-dark' : 'on-light') }, [
        el('span', { class: 'badge-sample' + (t[1] > 16 ? ' big' : '') }, ['Alice Example']),
        badgeSvg(d, t[0], t[1]),
      ]);
    });
    this.previews.replaceChildren.apply(this.previews, tiles);
  };

  Designer.prototype.upload = function (file, target, status) {
    var self = this;
    if (file.size > MAX_UPLOAD) {
      status.textContent = 'The image is over 1 MiB.';
      return;
    }
    var csrf = this.form ? this.form.querySelector('input[name="csrf"]') : null;
    status.textContent = 'Uploading…';
    fetch(cfg.getAttribute('data-upload'), {
      method: 'POST',
      body: file,
      credentials: 'same-origin',
      headers: { 'X-Prism-Csrf': csrf ? csrf.value : '', 'Content-Type': file.type || 'application/octet-stream' },
    })
      .then(function (res) {
        return res.json().then(function (j) { return { ok: res.ok, j: j }; }, function () { return { ok: false, j: { error: 'The image could not be uploaded (HTTP ' + res.status + ').' } }; });
      })
      .then(function (r) {
        if (r.ok && r.j.url) {
          target.image = r.j.url;
          self.changed(true);
          self.note.textContent = 'Image uploaded. Press Save changes to keep it.';
        } else {
          status.textContent = r.j.error || 'The image could not be uploaded.';
        }
      })
      .catch(function () {
        status.textContent = 'Prism could not be reached; the image was not uploaded.';
      });
  };

  // The box is drawn again after every save (the section is replaced),
  // so each new one is taken over in turn.
  function mount() {
    var box = document.getElementById('verification.badges');
    if (!box || box.hasAttribute('data-designed')) return;
    box.setAttribute('data-designed', '');
    new Designer(box);
  }
  mount();
  new MutationObserver(mount).observe(document.documentElement, { childList: true, subtree: true });
})();
