// Shared real-time sync (MQTT over WSS + BroadcastChannel + localStorage)
// Used by index.html (TV), admin.html (Admin), and guest.html (Guest)

(function (global) {
  const MQTT_BROKERS = [
    'wss://broker.emqx.io:8084/mqtt',
    'wss://broker.hivemq.com:8884/mqtt'
  ];

  function generateRoomCode() {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    let code = '';
    for (let i = 0; i < 4; i++) {
      code += chars.charAt(Math.floor(Math.random() * chars.length));
    }
    return code;
  }

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#039;');
  }

  function computeRankedGuesses(guesses, actualCount, rule) {
    const ranked = guesses.map(entry => {
      const numericGuess = Number(entry.guess);
      const diff = numericGuess - actualCount;
      const absDiff = Math.abs(diff);
      const busted = rule === 'under' && numericGuess > actualCount;
      return { ...entry, guess: numericGuess, diff, absDiff, busted };
    });

    ranked.sort((a, b) => {
      if (a.busted !== b.busted) return a.busted ? 1 : -1;
      if (a.absDiff !== b.absDiff) return a.absDiff - b.absDiff;
      return (a.timestamp || 0) - (b.timestamp || 0);
    });
    return ranked;
  }

  function createRoomSync(options) {
    const role = options.role || 'guest'; // 'tv' | 'admin' | 'guest'
    const onStateChange = options.onStateChange || (() => {});
    const onNewGuess = options.onNewGuess || (() => {});
    const onRevealTrigger = options.onRevealTrigger || (() => {});
    const onStatusChange = options.onStatusChange || (() => {});
    const onClear = options.onClear || (() => {});
    const onDelete = options.onDelete || (() => {});

    const clientId = `tg-${role}-${Math.random().toString(36).slice(2, 9)}`;
    let brokerIndex = 0;
    let mqttClient = null;
    let bcChannel = null;
    let mqttConnected = false;
    let connectTimer = null;

    const state = {
      roomCode: options.roomCode || generateRoomCode(),
      guesses: [],
      actualCount: null,
      rule: 'closest',
      revealed: false,
      revealTriggeredAt: 0,
      lastHandledRevealAt: 0
    };

    function topicBase() {
      return `anujmishra11/thanksgiving-jar/v1/${state.roomCode}`;
    }

    function saveLocal() {
      if (role === 'guest') return;
      try {
        localStorage.setItem(
          `tg_room_${state.roomCode}`,
          JSON.stringify({
            guesses: state.guesses,
            actualCount: state.actualCount,
            rule: state.rule,
            revealed: state.revealed,
            revealTriggeredAt: state.revealTriggeredAt
          })
        );
      } catch (e) {}
    }

    function loadLocal() {
      if (role === 'guest') return;
      try {
        const raw = localStorage.getItem(`tg_room_${state.roomCode}`);
        if (!raw) return;
        const saved = JSON.parse(raw);
        if (Array.isArray(saved.guesses)) state.guesses = saved.guesses;
        if (typeof saved.actualCount === 'number' && saved.actualCount > 0) state.actualCount = saved.actualCount;
        if (saved.rule) state.rule = saved.rule;
        if (typeof saved.revealed === 'boolean') state.revealed = saved.revealed;
        if (typeof saved.revealTriggeredAt === 'number') {
          state.revealTriggeredAt = saved.revealTriggeredAt;
          state.lastHandledRevealAt = saved.revealTriggeredAt;
        }
      } catch (e) {}
    }

    function publish(eventType, payload = {}) {
      const envelope = {
        type: eventType,
        sender: clientId,
        roomCode: state.roomCode,
        payload,
        sentAt: Date.now()
      };

      if (bcChannel) {
        try { bcChannel.postMessage(envelope); } catch (e) {}
      }

      if (mqttClient && mqttClient.connected) {
        try {
          const retain = eventType === 'meta';
          mqttClient.publish(`${topicBase()}/${eventType}`, JSON.stringify(envelope), { qos: 0, retain });
        } catch (e) {}
      }
    }

    function applyMeta(patch, allowReveal) {
      if (typeof patch.actualCount === 'number' && patch.actualCount > 0) {
        state.actualCount = patch.actualCount;
      } else if (patch.actualCount === null) {
        state.actualCount = null;
      }
      if (patch.rule) state.rule = patch.rule;
      if (typeof patch.revealed === 'boolean') state.revealed = patch.revealed;
      if (typeof patch.revealTriggeredAt === 'number') state.revealTriggeredAt = patch.revealTriggeredAt;

      saveLocal();
      onStateChange(state);

      if (
        allowReveal &&
        state.revealed &&
        state.actualCount > 0 &&
        state.guesses.length > 0 &&
        state.revealTriggeredAt > state.lastHandledRevealAt
      ) {
        state.lastHandledRevealAt = state.revealTriggeredAt;
        onRevealTrigger(state);
      }
    }

    function handleEnvelope(env) {
      if (!env || env.sender === clientId) return;
      if (env.roomCode && env.roomCode !== state.roomCode) return;

      const { type, payload } = env;

      if (type === 'guess' && payload && payload.id) {
        const dupId = state.guesses.some(g => g.id === payload.id);
        const dupName = payload.name && state.guesses.some(g => g.name.trim().toLowerCase() === payload.name.trim().toLowerCase());
        if (!dupId && !dupName) {
          state.guesses.unshift(payload);
          state.guesses.sort((a, b) => (b.timestamp || 0) - (a.timestamp || 0));
          saveLocal();
          onStateChange(state);
          onNewGuess(payload, state);
        }
      } else if (type === 'delete' && payload && payload.id) {
        state.guesses = state.guesses.filter(g => g.id !== payload.id);
        saveLocal();
        onStateChange(state);
        onDelete(payload.id);
      } else if (type === 'clear') {
        state.guesses = [];
        saveLocal();
        onStateChange(state);
        onClear();
      } else if (type === 'meta' && payload) {
        applyMeta(payload, true);
      } else if (type === 'sync-req') {
        if (role !== 'guest') {
          publish('sync-res', {
            guesses: state.guesses,
            actualCount: state.actualCount,
            rule: state.rule,
            revealed: state.revealed,
            revealTriggeredAt: state.revealTriggeredAt
          });
        }
      } else if (type === 'sync-res' && payload) {
        if (Array.isArray(payload.guesses)) {
          const ids = new Set(state.guesses.map(g => g.id));
          let added = false;
          payload.guesses.forEach(g => {
            if (g && g.id && !ids.has(g.id)) {
              state.guesses.push(g);
              ids.add(g.id);
              added = true;
            }
          });
          if (added) {
            state.guesses.sort((a, b) => (b.timestamp || 0) - (a.timestamp || 0));
          }
        }
        applyMeta(payload, false);
      }
    }

    function connect() {
      loadLocal();
      onStateChange(state);

      if (bcChannel) bcChannel.close();
      if (typeof BroadcastChannel !== 'undefined') {
        bcChannel = new BroadcastChannel(`thanksgiving-jar-${state.roomCode}`);
        bcChannel.onmessage = evt => handleEnvelope(evt.data);
      }

      if (typeof mqtt === 'undefined') {
        onStatusChange(false, 'Local Tab Sync Only');
        return;
      }

      if (mqttClient) {
        try { mqttClient.end(true); } catch (e) {}
      }
      clearTimeout(connectTimer);

      const url = MQTT_BROKERS[brokerIndex % MQTT_BROKERS.length];
      connectTimer = setTimeout(() => {
        if (!mqttConnected && brokerIndex < MQTT_BROKERS.length - 1) {
          brokerIndex += 1;
          connect();
        }
      }, 4500);

      mqttClient = mqtt.connect(url, {
        clientId,
        clean: true,
        connectTimeout: 4000,
        reconnectPeriod: 3000
      });

      mqttClient.on('connect', () => {
        clearTimeout(connectTimer);
        mqttConnected = true;
        onStatusChange(true, 'Live WiFi & Internet Sync Connected');
        mqttClient.subscribe(`${topicBase()}/+`, err => {
          if (!err) publish('sync-req', {});
        });
      });

      mqttClient.on('message', (_topic, msg) => {
        try {
          handleEnvelope(JSON.parse(msg.toString()));
        } catch (e) {}
      });

      mqttClient.on('offline', () => {
        mqttConnected = false;
        onStatusChange(false, 'Reconnecting Live Sync...');
      });
    }

    return {
      state,
      connect,
      setRoomCode(newCode) {
        state.roomCode = newCode;
        state.guesses = [];
        state.actualCount = null;
        state.revealed = false;
        state.revealTriggeredAt = 0;
        state.lastHandledRevealAt = 0;
        connect();
      },
      submitGuess(name, guess, source) {
        const entry = {
          id: Date.now().toString(36) + '-' + Math.random().toString(36).slice(2, 7),
          name: name.trim(),
          guess: Number(guess),
          timestamp: Date.now(),
          source
        };
        state.guesses.unshift(entry);
        saveLocal();
        publish('guess', entry);
        onStateChange(state);
        return entry;
      },
      isNameTaken(name) {
        const clean = String(name || '').trim().toLowerCase();
        return state.guesses.some(g => g.name.trim().toLowerCase() === clean);
      },
      deleteGuess(id) {
        state.guesses = state.guesses.filter(g => g.id !== id);
        saveLocal();
        publish('delete', { id });
        onStateChange(state);
      },
      clearGuesses() {
        state.guesses = [];
        saveLocal();
        publish('clear', {});
        onStateChange(state);
      },
      updateMeta(patch) {
        applyMeta(patch, false);
        publish('meta', patch);
      },
      triggerReveal() {
        const now = Date.now();
        const patch = { revealed: true, revealTriggeredAt: now };
        applyMeta(patch, false);
        publish('meta', patch);
        onRevealTrigger(state);
      },
      resetRound() {
        state.guesses = [];
        state.actualCount = null;
        state.revealed = false;
        state.revealTriggeredAt = 0;
        state.lastHandledRevealAt = 0;
        saveLocal();
        publish('clear', {});
        publish('meta', { actualCount: null, revealed: false, revealTriggeredAt: 0 });
        onStateChange(state);
      }
    };
  }

  global.ThanksgivingSync = {
    generateRoomCode,
    escapeHtml,
    computeRankedGuesses,
    createRoomSync
  };
})(window);
