// The admin pages' live editing. Loaded by every signed-in page, from this
// origin. A form inside a section (an element with `data-section`) is sent
// with fetch, and the answer replaces that section and the page's
// refreshed blocks in place; everything else, and every page without this
// script, works as plain links and forms.
//
// It never parses anyone else's text: what it inserts is Prism's own
// markup, escaped by its templates. It sets no style attribute and never
// touches the history, so there is no history cache to turn off.
(function () {
  'use strict';

  var FAILED = 'Prism could not be reached; nothing here changed.';

  // The section an element sits in.
  function sectionOf(el) {
    var s = el && el.closest ? el.closest('[data-section]') : null;
    return s && s.id ? s : null;
  }

  // A section waiting for its answer: marked busy, its buttons off. What
  // was turned off is turned on again by `idle`.
  function busy(section) {
    section.setAttribute('aria-busy', 'true');
    var off = [];
    Array.prototype.forEach.call(section.querySelectorAll('button'), function (b) {
      if (!b.disabled) {
        b.disabled = true;
        off.push(b);
      }
    });
    return off;
  }

  function idle(section, off) {
    section.removeAttribute('aria-busy');
    off.forEach(function (b) { b.disabled = false; });
  }

  // A notice first in `section`, replacing one that is there.
  function putNotice(section, notice) {
    var first = section.firstElementChild;
    if (first && first.classList.contains('notice')) first.remove();
    section.insertBefore(notice, section.firstChild);
  }

  function notice(text, role, bad) {
    var p = document.createElement('p');
    p.className = bad ? 'notice bad' : 'notice';
    p.setAttribute('role', role);
    p.textContent = text;
    return p;
  }

  // The `open` of every fold of `from` passes to the fold of `to` with the
  // same id, so a fold the operator opened stays open.
  function keepOpen(from, to) {
    if (!from || !to) return;
    Array.prototype.forEach.call(from.querySelectorAll('details[id]'), function (d) {
      var twin = to.querySelector('details[id="' + d.id + '"]') || (to.id === d.id ? to : null);
      if (twin) twin.open = d.open;
    });
  }

  function replace(old, fresh) {
    keepOpen(old, fresh);
    old.replaceWith(fresh);
  }

  // Focus after a swap: the first field marked invalid, else the
  // submitter's own element or its twin, else the section's first
  // heading. The page does not scroll.
  function focusAfter(section, submitter) {
    if (!section) return;
    var target = section.querySelector('[aria-invalid="true"]');
    if (!target && submitter) {
      if (submitter.id) target = document.getElementById(submitter.id);
      if (!target) {
        var action = submitter.form ? submitter.form.getAttribute('action') : null;
        var text = submitter.textContent;
        target = Array.prototype.find.call(section.querySelectorAll('button'), function (b) {
          return b.form && b.form.getAttribute('action') === action && b.textContent === text;
        }) || null;
      }
    }
    if (!target) {
      target = section.querySelector('h1, h2, h3, h4') || section;
      if (!target.hasAttribute('tabindex')) target.setAttribute('tabindex', '-1');
    }
    if (target.focus) target.focus({ preventScroll: true });
  }

  // The answer cut to `id`: the section (or a bare notice for it) first,
  // then the page's refreshed blocks, each replacing its element.
  function swap(html, id, wasPost, ok, submitter) {
    var tpl = document.createElement('template');
    tpl.innerHTML = html;
    var tops = Array.prototype.slice.call(tpl.content.children);
    var current = document.getElementById(id);
    var section = current;
    var first = tops[0];
    if (first && current && first.hasAttribute('data-section')) {
      tops.shift();
      replace(current, first);
      section = first;
      // A save whose page says nothing of it: say it was saved. Not over
      // a refusal's problems, nor on a confirmation.
      if (wasPost && ok && !section.querySelector(':scope > .notice, :scope > [role="alert"]') && !section.hasAttribute('data-step')) {
        putNotice(section, notice('Saved.', 'status', false));
      }
    } else if (first && current && first.classList.contains('notice')) {
      tops.shift();
      putNotice(current, first);
    }
    tops.forEach(function (el) {
      var old = el.id ? document.getElementById(el.id) : null;
      if (old && old !== section) replace(old, el);
    });
    focusAfter(section, submitter);
  }

  // The answer for this page is used in place; one that ended elsewhere
  // is a navigation; a page without a section (signed out, not found) is
  // the whole page.
  function answer(res, id, wasPost, submitter) {
    var here = !res.redirected || new URL(res.url).pathname === location.pathname;
    var cut = res.headers.get('X-Prism-Section');
    if (cut && here) {
      return res.text().then(function (html) { swap(html, cut, wasPost, res.ok, submitter); });
    }
    if (res.redirected) {
      location.assign(res.url);
      return null;
    }
    return res.text().then(function (html) {
      var doc = new DOMParser().parseFromString(html, 'text/html');
      document.title = doc.title;
      document.body.replaceWith(doc.body);
    });
  }

  function send(section, url, init, wasPost, submitter) {
    var off = busy(section);
    init.headers = { 'X-Prism-Target': section.id };
    init.credentials = 'same-origin';
    fetch(url, init)
      .then(function (res) { return answer(res, section.id, wasPost, submitter); })
      .catch(function () {
        if (document.body.contains(section)) putNotice(section, notice(FAILED, 'alert', true));
        idle(section, off);
        if (submitter && submitter.focus) submitter.focus({ preventScroll: true });
      })
      .then(function () {
        if (document.body.contains(section)) idle(section, off);
      });
  }

  document.addEventListener('submit', function (event) {
    var form = event.target;
    if (!(form instanceof HTMLFormElement) || form.method !== 'post' || form.hasAttribute('data-full')) return;
    var section = sectionOf(form);
    if (!section) return;
    event.preventDefault();
    var body = new URLSearchParams(new FormData(form));
    var submitter = event.submitter || null;
    if (submitter && submitter.name) body.append(submitter.name, submitter.value);
    send(section, form.action, { method: 'POST', body: body }, true, submitter);
  });

  // A people list's filter (`data-filter` names its rows' list): rows
  // whose `data-name` lacks the typed text are hidden, in the page.
  document.addEventListener('input', function (event) {
    var box = event.target;
    if (!box || !box.getAttribute || !box.hasAttribute('data-filter')) return;
    var rows = document.getElementById(box.getAttribute('data-filter'));
    if (!rows) return;
    var want = box.value.trim().replace(/^@/, '').toLowerCase();
    Array.prototype.forEach.call(rows.querySelectorAll('li[data-name]'), function (li) {
      li.hidden = want !== '' && li.getAttribute('data-name').indexOf(want) === -1;
    });
  });

  document.addEventListener('click', function (event) {
    var link = event.target && event.target.closest ? event.target.closest('a[data-get]') : null;
    if (!link || event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    var section = sectionOf(link);
    if (!section) return;
    event.preventDefault();
    send(section, link.href, { method: 'GET' }, false, null);
  });
})();
