/* Venda de copos FlashZ · conexão com o Supabase.
   Oferece ao app a mesma interface de banco que ele já usava
   (collection/doc, add/update/set/delete, onSnapshot), gravando nas tabelas do Supabase. */
(() => {
  const C = window.COPOS_CFG || {};
  const ok = C.url && C.anonKey && !/COLE_AQUI/.test(C.url + C.anonKey);
  const sb = ok ? window.supabase.createClient(C.url, C.anonKey, { auth: { persistSession: true, autoRefreshToken: true } }) : null;

  // campos financeiros da operação ficam em tabela separada, que só o dono lê
  const PRIV = ['custo', 'custoBase', 'impostos', 'royalties', 'outros', 'taxaCartao', 'cartaoPct'];
  const SUB = { vendedores: 'vendedores', movimentos: 'movimentos', declaracoes: 'declaracoes' };
  let papel = null;

  const erro = e => {
    const m = String(e?.message || e || '');
    if (e?.code === '42501' || /permission|policy|sem permiss|row-level/i.test(m)) return { code: 'invalid_argument', message: m };
    return { code: 'unavailable', message: m };
  };
  const chk = r => { if (r.error) throw erro(r.error); return r.data; };
  const split = c => {
    const pub = {}, priv = {};
    for (const [k, v] of Object.entries(c || {})) (PRIV.includes(k) ? priv : pub)[k] = v;
    return { pub, priv };
  };
  const snap = rows => ({
    docs: rows.map(r => ({ id: String(r.id), exists: true, data: () => r.data })),
    size: rows.length, empty: !rows.length, metadata: { fromCache: false, hasPendingWrites: false }
  });
  const parse = path => {
    const p = path.split('/');
    if (p[0] !== 'operacoes') throw new TypeError('caminho desconhecido: ' + path);
    return { op: p[1] || null, sub: p[2] ? SUB[p[2]] : null, id: p[3] || null };
  };

  async function load(path) {
    const { op, sub } = parse(path);
    if (!op) {
      const ops = chk(await sb.from('operacoes').select('id,data'));
      if (papel === 'dono') {
        const cs = chk(await sb.from('operacoes_custos').select('id,data'));
        const m = Object.fromEntries(cs.map(c => [c.id, c.data]));
        return ops.map(o => ({ id: o.id, data: { ...o.data, ...(m[o.id] || {}) } }));
      }
      return ops;
    }
    if (sub === 'declaracoes') {
      const ds = chk(await sb.from('declaracoes').select('id,vendedor,data').eq('op', op));
      return ds.map(d => ({ id: d.id, data: { ...d.data, v: d.vendedor } }));
    }
    return chk(await sb.from(sub).select('id,data').eq('op', op));
  }

  function watch(path, next, fail) {
    const { op, sub } = parse(path);
    const tables = !op ? ['operacoes', 'operacoes_custos'] : [sub];
    let alive = true, t = null, busy = false, again = false;
    const run = async () => {
      if (busy) { again = true; return; }
      busy = true;
      try { const rows = await load(path); if (alive) next(snap(rows)); }
      catch (e) { if (alive) console.warn('Falha ao ler', path, e); }
      busy = false;
      if (again && alive) { again = false; run(); }
    };
    const soon = () => { clearTimeout(t); t = setTimeout(run, 200); };
    run();
    const ch = sb.channel('w-' + path + '-' + Math.random().toString(36).slice(2));
    for (const table of tables) ch.on('postgres_changes', { event: '*', schema: 'public', table }, soon);
    ch.subscribe();
    const iv = setInterval(run, 30000);
    const vis = () => { if (document.visibilityState === 'visible') soon(); };
    document.addEventListener('visibilitychange', vis);
    return () => { alive = false; clearInterval(iv); clearTimeout(t); document.removeEventListener('visibilitychange', vis); sb.removeChannel(ch); };
  }

  const mesclar = async (tabela, id, patch) => chk(await sb.rpc('mesclar', { p_tabela: tabela, p_id: String(id), p_patch: patch }));

  const db = {
    collection(path) {
      return {
        path,
        onSnapshot: (next, fail) => watch(path, next, fail),
        get: async () => snap(await load(path)),
        async add(data) {
          const { op, sub } = parse(path);
          if (!sub || sub === 'declaracoes') throw new TypeError('add não suportado em ' + path);
          const r = chk(await sb.from(sub).insert({ op, data }).select('id').single());
          return { id: r.id };
        },
        doc: id => db.doc(path + '/' + id)
      };
    },
    doc(path) {
      const { op, sub, id } = parse(path);
      return {
        path, id: id || op,
        async get() {
          const rows = await load(sub ? path.split('/').slice(0, 3).join('/') : 'operacoes');
          const r = rows.find(x => String(x.id) === String(id || op));
          return { id: id || op, exists: !!r, data: () => r?.data, metadata: { fromCache: false } };
        },
        async set(c) {
          if (sub) throw new TypeError('set só em operações');
          const { pub, priv } = split(c);
          chk(await sb.from('operacoes').upsert({ id: op, data: pub }));
          chk(await sb.from('operacoes_custos').upsert({ id: op, data: priv }));
        },
        async update(c) {
          if (!sub) {
            const { pub, priv } = split(c);
            if (Object.keys(pub).length) await mesclar('operacoes', op, pub);
            if (Object.keys(priv).length) await mesclar('operacoes_custos', op, priv);
            return;
          }
          if (sub === 'declaracoes') throw new TypeError('declaração é só do vendedor');
          await mesclar(sub, id, c);
        },
        async delete() {
          if (!sub) { chk(await sb.from('operacoes').delete().eq('id', op)); return; }
          chk(await sb.from(sub).delete().eq('id', id));
        }
      };
    }
  };

  const assets = {
    async upload(file) {
      const ext = (file.name.split('.').pop() || 'jpg').toLowerCase().replace(/[^a-z0-9]/g, '');
      const path = Date.now() + '-' + Math.random().toString(36).slice(2, 8) + '.' + ext;
      chk(await sb.storage.from('artes').upload(path, file, { contentType: file.type, upsert: false }));
      return { id: path, url: sb.storage.from('artes').getPublicUrl(path).data.publicUrl };
    }
  };

  async function perfil() {
    const { data: { session } } = await sb.auth.getSession();
    if (!session) return null;
    const r = await sb.from('perfis').select('papel,email').eq('user_id', session.user.id).maybeSingle();
    papel = r.data?.papel || 'pendente';
    return { email: session.user.email, id: session.user.id, papel };
  }

  window.COPOS = {
    pronto: ok, sb, db, assets, perfil,
    get papel() { return papel; },
    entrar: (email, senha) => sb.auth.signInWithPassword({ email, password: senha }),
    criar: (email, senha) => sb.auth.signUp({ email, password: senha, options: { emailRedirectTo: location.origin + location.pathname } }),
    recuperar: email => sb.auth.resetPasswordForEmail(email, { redirectTo: location.origin + location.pathname }),
    novaSenha: senha => sb.auth.updateUser({ password: senha }),
    sair: () => sb.auth.signOut(),
    equipe: async () => chk(await sb.from('perfis').select('user_id,email,papel,criado').order('criado')),
    definirPapel: async (uid, p) => chk(await sb.from('perfis').update({ papel: p }).eq('user_id', uid)),
    removerPerfil: async uid => chk(await sb.from('perfis').delete().eq('user_id', uid))
  };
})();
