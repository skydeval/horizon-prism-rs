// The admin pages' live editing. Loaded by every signed-in page, from this
// origin. A form inside a section (an element with `data-section`) is sent
// with fetch, and the answer replaces that section and the page's
// refreshed blocks in place. A link or a GET form marked `data-get` is
// fetched the same way for its section, or for the section it names; with
// `data-push` the address follows it. A link marked `data-page` (a tab)
// swaps the whole page in place and the address follows; Back and Forward
// swap it back. Everything else, and every page without this script, works
// as plain links and forms. A box of the invites chart (`data-load`)
// fetches its invitees the first time it opens.
//
// It never parses anyone else's text: what it inserts is Prism's own
// markup, escaped by its templates. It sets no style attribute. The
// history it writes holds only addresses of Prism's own pages.
(function () {
  'use strict';

  var FAILED = 'Prism could not be reached; nothing here changed.';

  // The section an element sits in.
  function sectionOf(el) {
    var s = el && el.closest ? el.closest('[data-section]') : null;
    return s && s.id ? s : null;
  }

  // The section a link or GET form is aimed at: the one its `data-get`
  // names, else the one it sits in.
  function aimedAt(el) {
    var named = el.getAttribute('data-get');
    var s = named ? document.getElementById(named) : null;
    return s && s.hasAttribute('data-section') ? s : sectionOf(el);
  }

  // The address `url`, as the page shown now: Back and Forward come back
  // to it in place.
  function remember(url) {
    var to = url.split('#')[0];
    if (!history.state || !history.state.prism) history.replaceState({ prism: true }, '', location.href);
    if (to !== location.href.split('#')[0]) history.pushState({ prism: true }, '', to);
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

  function focusOn(target) {
    if (!target.hasAttribute('tabindex') && !target.matches('a[href], button, input, select, textarea')) target.setAttribute('tabindex', '-1');
    if (target.focus) target.focus({ preventScroll: true });
  }

  // Focus after a swap: a submitter outside the section keeps it (a
  // filter); else the first field marked invalid, else the submitter's own
  // element or its twin, else the section's first heading. The page does
  // not scroll.
  function focusAfter(section, submitter) {
    if (!section) return;
    if (submitter && document.body.contains(submitter) && !section.contains(submitter)) {
      if (submitter.focus) submitter.focus({ preventScroll: true });
      return;
    }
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
    focusOn(target || section.querySelector('h1, h2, h3, h4') || section);
  }

  // The answer cut to `id`: the section (or a bare notice for it) first,
  // then the page's refreshed blocks, each replacing its element.
  // Prism's own markup, as nodes.
  function parsed(html) {
    var tpl = document.createElement('template');
    tpl.innerHTML = html;
    return tpl.content;
  }

  function swap(html, id, wasPost, ok, submitter) {
    var tops = Array.prototype.slice.call(parsed(html).children);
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

  // A whole page of this admin in place of the one shown.
  function wholePage(html) {
    var doc = new DOMParser().parseFromString(html, 'text/html');
    document.title = doc.title;
    document.body.replaceWith(doc.body);
  }

  // The answer for this page is used in place; one that ended elsewhere
  // is a navigation; a page without a section (signed out, not found) is
  // the whole page. `push`: the address to show once it is in place.
  function answer(res, id, wasPost, submitter, push) {
    var here = !res.redirected || new URL(res.url).pathname === location.pathname;
    var cut = res.headers.get('X-Prism-Section');
    if (cut && here) {
      return res.text().then(function (html) {
        swap(html, cut, wasPost, res.ok, submitter);
        if (push) remember(push);
      });
    }
    if (res.redirected) {
      location.assign(res.url);
      return null;
    }
    return res.text().then(function (html) {
      wholePage(html);
      if (push) remember(push);
    });
  }

  function send(section, url, init, wasPost, submitter, push) {
    var off = busy(section);
    init.headers = { 'X-Prism-Target': section.id };
    init.credentials = 'same-origin';
    fetch(url, init)
      .then(function (res) { return answer(res, section.id, wasPost, submitter, push); })
      .catch(function () {
        if (document.body.contains(section)) putNotice(section, notice(FAILED, 'alert', true));
        idle(section, off);
        if (submitter && submitter.focus) submitter.focus({ preventScroll: true });
      })
      .then(function () {
        if (document.body.contains(section)) idle(section, off);
      });
  }

  // The page at `url` in place of this one: a tab, or Back and Forward
  // (`push` false). One that ends on another path is a navigation.
  function page(url, push) {
    var path = new URL(url, location.href).pathname;
    fetch(url, { credentials: 'same-origin' })
      .then(function (res) {
        if (res.redirected && new URL(res.url).pathname !== path) {
          location.assign(res.url);
          return null;
        }
        return res.text().then(function (html) {
          var y = window.scrollY;
          wholePage(html);
          if (push) remember(url);
          window.scrollTo(0, y);
          var tab = document.querySelector('#tabs [aria-current="page"]');
          var heading = document.querySelector('main h1');
          if (tab || heading) focusOn(tab || heading);
        });
      })
      .catch(function () { location.assign(url); });
  }

  document.addEventListener('submit', function (event) {
    var form = event.target;
    if (!(form instanceof HTMLFormElement) || form.hasAttribute('data-full')) return;
    var submitter = event.submitter || null;
    if (form.method === 'get') {
      if (!form.hasAttribute('data-get')) return;
      var target = aimedAt(form);
      if (!target) return;
      event.preventDefault();
      var url = new URL(form.action, location.href);
      var query = new URLSearchParams();
      new FormData(form).forEach(function (v, k) {
        if (v !== '') query.append(k, String(v));
      });
      url.search = query.toString();
      send(target, url.href, { method: 'GET' }, false, submitter, form.hasAttribute('data-push') ? url.href : null);
      return;
    }
    if (form.method !== 'post') return;
    var section = sectionOf(form);
    if (!section) return;
    event.preventDefault();
    var body = new URLSearchParams(new FormData(form));
    if (submitter && submitter.name) body.append(submitter.name, submitter.value);
    send(section, form.action, { method: 'POST', body: body }, true, submitter, null);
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
    if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    var from = event.target && event.target.closest ? event.target : null;
    if (!from) return;
    var tab = from.closest('a[data-page]');
    if (tab) {
      event.preventDefault();
      page(tab.href, true);
      return;
    }
    var link = from.closest('a[data-get]');
    if (!link) return;
    var section = aimedAt(link);
    if (!section) return;
    event.preventDefault();
    send(section, link.href, { method: 'GET' }, false, null, link.hasAttribute('data-push') ? link.href : null);
  });

  // A box of the invites chart (a `details` with `data-load`): the first
  // time it opens, its invitees are fetched, Prism's own markup, into its
  // `data-children` element.
  document.addEventListener('toggle', function (event) {
    var box = event.target;
    if (!box || !box.hasAttribute || !box.open || !box.hasAttribute('data-load') || box.hasAttribute('data-loaded')) return;
    var into = box.querySelector('[data-children]');
    if (!into) return;
    box.setAttribute('data-loaded', '');
    fetch(box.getAttribute('data-load'), { credentials: 'same-origin' })
      .then(function (res) {
        if (!res.ok) throw new Error('status');
        return res.text();
      })
      .then(function (html) { into.replaceChildren(parsed(html)); })
      .catch(function () {
        box.removeAttribute('data-loaded');
        into.replaceChildren(notice(FAILED, 'alert', true));
      });
  }, true);

  // Back and Forward over addresses this script wrote: the page they name,
  // in place.
  window.addEventListener('popstate', function (event) {
    if (event.state && event.state.prism) page(location.href, false);
  });
})();
