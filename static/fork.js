// What this fork adds to the pages, attached by event delegation like app.js:
// rows that fold, cards that fold, the random pick and Clear Done on a board,
// the Freshservice rows, live updates, the kiosk view, and the API key on the
// settings page.
(function () {
  'use strict';

  function store(kind) {
    try { return window[kind]; } catch (e) { return null; }
  }
  function getItem(kind, key) {
    try { return store(kind).getItem(key); } catch (e) { return null; }
  }
  function setItem(kind, key, value) {
    try { store(kind).setItem(key, value); } catch (e) { /* storage disabled */ }
  }

  var kiosk = document.body.classList.contains('kiosk');

  // --- Rows fold. A row of the board starts folded on every load; the two
  // Freshservice rows remember whether they were open, because htmx draws
  // them again at every refresh.

  var fsKeys = { helpdesk: 'helpdeskRowOpen', unassigned: 'unassignedRowOpen' };

  function setRowOpen(header, open) {
    var body = document.getElementById(header.getAttribute('aria-controls'));
    if (!body) { return; }
    body.hidden = !open;
    header.setAttribute('aria-expanded', open ? 'true' : 'false');
  }

  function restoreFreshserviceRows(root) {
    root.querySelectorAll('[data-toggle-row]').forEach(function (header) {
      var key = fsKeys[header.dataset.toggleRow];
      if (key) { setRowOpen(header, kiosk || getItem('localStorage', key) === 'true'); }
    });
  }

  // --- The random pick: the die on a To Do column moves one of its cards to
  // the top and rings it in red, until the card leaves the column.

  var PICKS = 'randomTodoPicks';

  function picks() {
    try { return JSON.parse(getItem('localStorage', PICKS)) || {}; } catch (e) { return {}; }
  }

  function setPick(listId, cardId) {
    var all = picks();
    if (cardId === null) { delete all[listId]; } else { all[listId] = cardId; }
    setItem('localStorage', PICKS, JSON.stringify(all));
  }

  function applyPicks() {
    document.querySelectorAll('.card.random-pick').forEach(function (card) { card.classList.remove('random-pick'); });
    var all = picks();
    Object.keys(all).forEach(function (listId) {
      var list = document.getElementById(listId);
      if (!list) { return; } // another board, or the kiosk of another one
      var card = list.querySelector(':scope > .card[data-id="' + all[listId] + '"]');
      if (!card) { setPick(listId, null); return; }
      card.classList.add('random-pick');
    });
  }

  function saveOrder(list) {
    var ids = Array.from(list.children)
      .filter(function (el) { return el.dataset.id; })
      .map(function (el) { return Number(el.dataset.id); });
    return fetch(list.closest('.board').dataset.orderUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ lane: Number(list.dataset.lane), order: ids })
    });
  }

  function pickRandom(button) {
    var list = button.closest('.lane').querySelector('.lane-cards');
    var cards = list.querySelectorAll(':scope > .card');
    if (!cards.length) { return; }
    var winner = cards[Math.floor(Math.random() * cards.length)];
    list.insertBefore(winner, list.firstChild);
    saveOrder(list);
    setPick(list.id, winner.dataset.id);
    applyPicks();
  }

  // --- Clear Done deletes every card in a Done column (of one row) for good.

  function clearDone(button) {
    if (!confirm(button.dataset.question)) { return; }
    var list = button.closest('.lane').querySelector('.lane-cards');
    var cards = Array.from(list.querySelectorAll(':scope > .card'));
    button.disabled = true;
    Promise.all(cards.map(function (card) {
      return fetch('/card/' + card.dataset.id + '/delete', { method: 'POST' }).then(function (res) {
        if (!res.ok) { throw new Error(res.status); }
        card.remove();
      });
    })).catch(function () {
      alert('Not every card could be deleted. Reloading the board.');
      location.reload();
    }).then(function () { button.disabled = false; });
  }

  // --- Clicks

  document.addEventListener('click', function (e) {
    var t = e.target;
    var header = t.closest('[data-toggle-row]');
    if (header) {
      var open = header.getAttribute('aria-expanded') !== 'true';
      setRowOpen(header, open);
      var key = fsKeys[header.dataset.toggleRow];
      if (key) { setItem('localStorage', key, open ? 'true' : 'false'); }
      return;
    }
    var fold = t.closest('.card-toggle');
    if (fold) { fold.closest('.card').classList.toggle('expanded'); return; }
    var die = t.closest('.die-btn');
    if (die) { pickRandom(die); return; }
    var clear = t.closest('.clear-done-btn');
    if (clear) { clearDone(clear); return; }
    var section = t.closest('[data-kiosk-section]');
    if (section) { showKioskSection(section.dataset.kioskSection); return; }
    var rotate = t.closest('#rotateKeyBtn');
    if (rotate) { rotateKey(rotate); return; }
    // Kiosk: a tap anywhere on a ticket opens it, in this window.
    var ticket = kiosk && t.closest('.fs-ticket');
    if (ticket && !t.closest('a')) {
      var link = ticket.querySelector('a[href]');
      if (link) { location.href = link.href; }
    }
  });

  // --- htmx

  if (kiosk && document.body.dataset.apiKey) {
    document.body.addEventListener('htmx:configRequest', function (e) {
      e.detail.headers['X-API-Key'] = document.body.dataset.apiKey;
    });
  }

  document.body.addEventListener('htmx:afterSwap', function (e) {
    var target = e.detail.target;
    if (!target || !target.id) { return; }
    if (target.id.indexOf('helpdesk') === 0 || target.id.indexOf('unassigned') === 0) {
      restoreFreshserviceRows(target);
      if (kiosk) {
        // Kiosk browsers usually block new tabs.
        target.querySelectorAll('a[target]').forEach(function (a) { a.removeAttribute('target'); });
      }
    }
  });

  // A card htmx has just drawn (new, edited, or a subtask ticked) is shown
  // open: the user was working in it.
  var loaded = false;
  document.body.addEventListener('htmx:load', function (e) {
    var el = e.detail.elt;
    if (loaded && el && el.classList && el.classList.contains('card')) {
      el.classList.add('expanded');
      applyPicks();
    }
  });

  // --- Live updates. When anybody changes the board, fetch it again and take
  // over the cards of every column. Cards that are open stay open. It waits
  // while a dialog is open or a card is being dragged. If the columns or rows
  // themselves changed, the page is reloaded.

  var live = document.querySelector('[data-live]');
  var pending = false;
  var refreshing = false;

  function busy() {
    return document.querySelector('.modal.show, .sortable-chosen, .sortable-drag') !== null;
  }

  function listIds(root) {
    return Array.from(root.querySelectorAll('.lane-cards')).map(function (l) { return l.id; }).join(' ');
  }

  function refresh() {
    if (refreshing) { pending = true; return; }
    if (busy()) { pending = true; setTimeout(retry, 1000); return; }
    refreshing = true;
    pending = false;
    fetch(location.href, { headers: { 'X-Requested-With': 'live-update' } }).then(function (res) {
      if (!res.ok) { throw new Error(res.status); }
      return res.text();
    }).then(function (html) {
      if (busy()) { pending = true; return; }
      var fresh = new DOMParser().parseFromString(html, 'text/html');
      if (listIds(fresh) !== listIds(document)) { location.reload(); return; }
      var open = {};
      document.querySelectorAll('.card.expanded').forEach(function (card) { open[card.id] = true; });
      document.querySelectorAll('.lane-cards').forEach(function (list) {
        var from = fresh.getElementById(list.id);
        var cards = Array.from(from.children).map(function (card) {
          var copy = document.importNode(card, true);
          if (open[copy.id]) { copy.classList.add('expanded'); }
          return copy;
        });
        list.replaceChildren.apply(list, cards);
        htmx.process(list);
      });
      applyPicks();
    }).catch(function () { /* the next event tries again */ }).then(function () {
      refreshing = false;
      if (pending) { setTimeout(retry, 1000); }
    });
  }

  function retry() { if (pending) { refresh(); } }

  if (live && window.EventSource) {
    new EventSource('/events').addEventListener('board-updated', refresh);
  }

  // --- Kiosk: one section at a time; the last one shown is remembered.

  function showKioskSection(slug) {
    if (!document.getElementById('kiosk-section-' + slug)) { return false; }
    document.querySelectorAll('.kiosk-section').forEach(function (el) {
      el.classList.toggle('active', el.id === 'kiosk-section-' + slug);
    });
    document.querySelectorAll('[data-kiosk-section]').forEach(function (btn) {
      btn.classList.toggle('active', btn.dataset.kioskSection === slug);
    });
    setItem('localStorage', 'kioskSection', slug);
    return true;
  }

  if (kiosk) {
    var last = getItem('localStorage', 'kioskSection');
    if (!last || !showKioskSection(last)) {
      var first = document.querySelector('[data-kiosk-section]');
      if (first) { showKioskSection(first.dataset.kioskSection); }
    }
    // The settings pages lead back here instead of to the list of boards.
    setItem('sessionStorage', 'kioskReturn', location.pathname + location.search);
  } else if (document.querySelector('[data-live]')) {
    setItem('sessionStorage', 'kioskReturn', '');
  }
  var back = document.querySelector('.back-to-board');
  var kioskReturn = getItem('sessionStorage', 'kioskReturn');
  if (back && kioskReturn && kioskReturn.charAt(0) === '/' && kioskReturn.charAt(1) !== '/') {
    back.setAttribute('href', kioskReturn);
  }

  // --- Settings: a new API key.

  function rotateKey(button) {
    if (!confirm(button.dataset.question)) { return; }
    fetch('/api/rotate-key', { method: 'POST' }).then(function (res) {
      if (!res.ok) { throw new Error(res.status); }
      return res.json();
    }).then(function (data) {
      document.getElementById('apiKeyDisplay').textContent = data.key;
      button.textContent = 'Key rotated';
    }).catch(function () { alert('The key could not be rotated.'); });
  }

  // --- On load

  // A link to a card (from search) opens the row it is in.
  if (location.hash.indexOf('#card-') === 0) {
    var target = document.getElementById(location.hash.slice(1));
    var row = target && target.closest('.row');
    if (row) {
      setRowOpen(row.querySelector('[data-toggle-row]'), true);
      target.classList.add('expanded');
      target.scrollIntoView({ block: 'center' });
    }
  }
  applyPicks();
  loaded = true;
})();
