/* ============================================================================
   roadmap_data.js — Recolector EN VIVO del Roadmap de Jobs (SQL Server Agent)
   ----------------------------------------------------------------------------
   Produce el MISMO JSON que espera el visor de referencia (roadmap_viewer.html):
     { generado, parametros{dias_historia,max_nivel,instancias[]},
       instancias[], jobs[], pasos[], horarios[], historial[],
       referencias[], linked[], errores[] }

   Dependencias (nivel >1): NO se leen TODOS los módulos de la instancia (eso se
   corta a 30s en instancias grandes). Se cargan BAJO DEMANDA solo los SP/vistas
   que los jobs realmente llaman, por lotes y con caché -> cada consulta es chica
   y nunca roza el timeout.  Air-gapped friendly.
   ============================================================================ */
'use strict';

/* ── Alias fijos de STF Group (nombre/IP/listener -> instancia del inventario) ──
   Se pueden ampliar con resolver_alias.json (opcional) en la carpeta del app.   */
const ALIAS_FIJOS = {
  'coclosqlaon1': 'SRVSQLNOD4',
  '192.168.0.114': 'SRVSQLNOD4',
  'srvsqlcluster2\\mssqlserver2': 'SRVSQLNOD5\\MSSQLSERVER2',
};

const lc = s => (s == null ? '' : String(s)).toLowerCase();
const normSrv = s => lc(s).trim().replace(/^(tcp|np):/, '').replace(/,\s*\d+$/, '');
const hostOf  = s => normSrv(s).split('\\')[0].trim();
const qn      = s => '[' + String(s).replace(/]/g, ']]') + ']';   // QUOTENAME para nombre de BD

/* ── SQL por instancia ────────────────────────────────────────────────────── */
const Q_INFO = `SET NOCOUNT ON;
SELECT @@SERVERNAME AS instancia,
       CAST(SERVERPROPERTY('Edition') AS varchar(128)) AS edicion,
       CAST(SERVERPROPERTY('ProductVersion') AS varchar(64)) AS version,
       CAST(CONNECTIONPROPERTY('local_net_address') AS varchar(64)) AS ip,
       DATEDIFF(MINUTE, GETUTCDATE(), GETDATE()) AS utc_offset_min;`;

const Q_AGENT = `SET NOCOUNT ON;
SELECT CASE WHEN EXISTS(SELECT 1 FROM master.dbo.sysprocesses WHERE program_name LIKE N'SQLAgent%')
            THEN N'En ejecución' ELSE N'Detenido' END AS estado_agente;`;

const Q_JOBS = `SET NOCOUNT ON;
SELECT CONVERT(varchar(36), j.job_id) AS job_id, j.name AS job, j.enabled AS habilitado,
       c.name AS categoria, SUSER_SNAME(j.owner_sid) AS propietario, j.description AS descripcion
FROM msdb.dbo.sysjobs j
LEFT JOIN msdb.dbo.syscategories c ON c.category_id = j.category_id;`;

const Q_STEPS = `SET NOCOUNT ON;
SELECT CONVERT(varchar(36), job_id) AS job_id, step_id, step_name AS paso, subsystem,
       command AS comando, database_name AS bd, proxy_id AS proxy, output_file_name AS archivo_salida,
       on_success_action, on_success_step_id, on_fail_action, on_fail_step_id,
       retry_attempts, retry_interval
FROM msdb.dbo.sysjobsteps ORDER BY job_id, step_id;`;

const Q_SCHED = `SET NOCOUNT ON;
SELECT CONVERT(varchar(36), js.job_id) AS job_id, s.enabled AS habilitado,
       s.freq_type, s.freq_interval, s.freq_subday_type, s.freq_subday_interval,
       s.freq_relative_interval, s.freq_recurrence_factor,
       s.active_start_date, s.active_end_date, s.active_start_time, s.active_end_time
FROM msdb.dbo.sysjobschedules js
JOIN msdb.dbo.sysschedules s ON s.schedule_id = js.schedule_id;`;

/* historial de los últimos @dias días (run_date entero YYYYMMDD) */
const Q_HIST = `SET NOCOUNT ON;
SELECT CONVERT(varchar(36), job_id) AS job_id, step_id, run_status,
       run_date, run_time, run_duration, message AS mensaje
FROM msdb.dbo.sysjobhistory
WHERE run_date >= @desde;`;

const Q_LINKED = `SET NOCOUNT ON;
SELECT name AS linked_server, data_source
FROM sys.servers WHERE is_linked = 1;`;

/* Jobs EJECUTÁNDOSE AHORA MISMO (aunque hayan arrancado antes / otro día).
   sysjobactivity de la última sesión del Agent, con inicio y sin parada.
   IMPORTANTE: sysjobactivity puede quedar con stop_execution_date = NULL de forma
   permanente si el Agent se reinició o el job terminó anormalmente (fila "fantasma").
   Por eso se descarta todo job que YA tenga una fila de finalización (paso 0) en el
   historial con fecha >= su inicio: ese ya terminó y NO está corriendo.          */
const Q_RUNNING = `SET NOCOUNT ON;
SELECT CONVERT(varchar(36), ja.job_id) AS job_id, ja.start_execution_date AS inicio
FROM msdb.dbo.sysjobactivity ja
JOIN (SELECT MAX(session_id) AS sid FROM msdb.dbo.syssessions) ss ON ja.session_id = ss.sid
WHERE ja.start_execution_date IS NOT NULL
  AND ja.stop_execution_date IS NULL
  AND NOT EXISTS (
    SELECT 1 FROM msdb.dbo.sysjobhistory h
    WHERE h.job_id = ja.job_id AND h.step_id = 0
      AND msdb.dbo.agent_datetime(h.run_date, h.run_time) >= ja.start_execution_date
  );`;

/* bases de usuario en línea -> para resolver "qué instancia aloja cada base"
   (un job que consulta la base C8 que vive en COTAMPA = cruce a COTAMPA).      */
const Q_DBS = `SET NOCOUNT ON;
SELECT name FROM sys.databases
WHERE database_id > 4 AND state_desc = 'ONLINE' AND source_database_id IS NULL;`;

/* (B) Recursos de la INSTANCIA: % CPU (del proceso SQL vs resto) y RAM (SQL y
   servidor). Requiere VIEW SERVER STATE; si no hay permiso, devuelve NULLs.    */
const Q_SRV_RES = `SET NOCOUNT ON;
DECLARE @cpu TABLE(sql_cpu INT, otros_cpu INT, idle INT);
BEGIN TRY
  INSERT INTO @cpu
  SELECT TOP 1 SQLp, 100 - Idle - SQLp, Idle
  FROM (
    SELECT
      r.value('(./Record/SchedulerMonitorEvent/SystemHealth/ProcessUtilization)[1]','int') AS SQLp,
      r.value('(./Record/SchedulerMonitorEvent/SystemHealth/SystemIdle)[1]','int')        AS Idle,
      r.value('(./Record/@id)[1]','int')                                                  AS rid
    FROM (SELECT CONVERT(xml, record) AS r
          FROM sys.dm_os_ring_buffers
          WHERE ring_buffer_type = N'RING_BUFFER_SCHEDULER_MONITOR'
            AND record LIKE '%<SystemHealth>%') AS x
  ) AS y
  ORDER BY rid DESC;
END TRY BEGIN CATCH END CATCH;
SELECT
  (SELECT TOP 1 sql_cpu   FROM @cpu) AS cpu_sql,
  (SELECT TOP 1 otros_cpu FROM @cpu) AS cpu_otros,
  (SELECT TOP 1 idle      FROM @cpu) AS cpu_idle,
  CAST((SELECT physical_memory_in_use_kb FROM sys.dm_os_process_memory) / 1024.0 AS INT) AS mem_sql_mb,
  CAST((SELECT physical_memory_kb        FROM sys.dm_os_sys_info)        / 1024.0 AS INT) AS mem_server_mb;`;

/* (A) Consumo por job de su ÚLTIMA ejecución, tomado de la tabla que llena el
   muestreador (msdb.dbo.JobResourceSamples, ver script _Audit_JobResourceSampler).
   Se queda con la corrida más reciente (run_start máximo) por job. Si la tabla aún
   no existe (muestreador no desplegado), devuelve vacío sin romper nada.         */
const Q_JOB_RES = `SET NOCOUNT ON;
IF OBJECT_ID('msdb.dbo.JobResourceSamples') IS NOT NULL
BEGIN
  SELECT LOWER(CONVERT(varchar(36), s.job_id)) AS job_id,
         s.cpu_ms, s.mem_kb, s.reads AS lecturas, s.writes AS escrituras,
         CONVERT(varchar(19), s.run_start, 126) AS run_start
  FROM msdb.dbo.JobResourceSamples s
  JOIN (SELECT job_id, MAX(run_start) AS mx FROM msdb.dbo.JobResourceSamples GROUP BY job_id) l
    ON l.job_id = s.job_id AND l.mx = s.run_start;
END
ELSE
  SELECT TOP 0
    CAST(NULL AS varchar(36)) AS job_id, CAST(NULL AS bigint) AS cpu_ms,
    CAST(NULL AS bigint) AS mem_kb, CAST(NULL AS bigint) AS lecturas,
    CAST(NULL AS bigint) AS escrituras, CAST(NULL AS varchar(19)) AS run_start;`;

/* ── DPA (SolarWinds Database Performance Analyzer) ─────────────────────────────
   Las métricas de recursos por instancia (CPU S.O., CPU SQL, memoria, Page Life
   Expectancy, latencia de disco) ya las muestrea DPA y viven en su repositorio
   dpa_repository.ignite (tablas CON_METRICS_TEN_MINUTE_<N>, una por instancia).
   Se leen con nombres de 3 partes desde la conexión a COCLOMSSQLPR1 (= PRUEBAS),
   que aloja el repositorio. Mapeo id->instancia en ignite.COND.                  */
const DPA_DB = 'dpa_repository';
/* OJO: el METRICS_ID de cada métrica es DISTINTO en cada instancia (cada
   CON_METRICS_NAMES_<n> numera por su cuenta). Por eso se resuelve por NOMBRE. */
const DPA_METRIC_NAMES = {
  'CPU Utilization': 'cpu_os',
  'Instance CPU Utilization': 'cpu_sql',
  'Memory Utilization': 'mem_pct',
  'Page Life Expectancy': 'ple',
  'SQL Disk Read Latency': 'read_lat',
  'SQL Disk Write Latency': 'write_lat',
};
const Q_DPA_MAP = `SET NOCOUNT ON;
SELECT ID, NAME, INSTANCE_NAME, IP_ADDRESS
FROM ${DPA_DB}.ignite.COND
WHERE DB_TYPE = 'SQL Server';`;

/* Sinónimos de todas las BDs de usuario, con su objeto base (puede ser de 4 partes
   [srv].[db].[esq].[obj] cuando apunta a otra instancia por linked server).     */
const Q_SYN = `SET NOCOUNT ON;
DECLARE @res TABLE(bd sysname, esquema sysname, nombre sysname, base nvarchar(1000));
DECLARE @db sysname, @sql nvarchar(max);
DECLARE c CURSOR LOCAL FAST_FORWARD FOR
  SELECT name FROM sys.databases
  WHERE database_id > 4 AND state_desc = 'ONLINE' AND source_database_id IS NULL;
OPEN c; FETCH NEXT FROM c INTO @db;
WHILE @@FETCH_STATUS = 0
BEGIN
  BEGIN TRY
    SET @sql = N'SELECT N''' + REPLACE(@db, '''', '''''') + N''', s.name, sy.name, sy.base_object_name
      FROM ' + QUOTENAME(@db) + N'.sys.synonyms sy
      JOIN ' + QUOTENAME(@db) + N'.sys.schemas s ON s.schema_id = sy.schema_id';
    INSERT INTO @res EXEC sp_executesql @sql;
  END TRY BEGIN CATCH END CATCH
  FETCH NEXT FROM c INTO @db;
END
CLOSE c; DEALLOCATE c;
SELECT bd, esquema, nombre, base FROM @res;`;

/* ── Utilidades de fecha del historial (run_date + run_time -> ISO; dur -> seg) ─ */
function histInicioISO(run_date, run_time) {
  const d = run_date | 0, t = run_time | 0;
  const Y = Math.floor(d / 10000), M = Math.floor(d / 100) % 100, D = d % 100;
  const h = Math.floor(t / 10000), mi = Math.floor(t / 100) % 100, s = t % 100;
  if (!Y) return null;
  const pad = (n, w = 2) => String(n).padStart(w, '0');
  return `${pad(Y, 4)}-${pad(M)}-${pad(D)}T${pad(h)}:${pad(mi)}:${pad(s)}`;
}
const durToSec = rd => { rd = rd | 0; return Math.floor(rd / 10000) * 3600 + Math.floor(rd / 100) % 100 * 60 + rd % 100; };

/* ── ¿objeto de sistema/catálogo? (no es una convergencia real) ─────────────── */
function esSistema(esq, obj) {
  const e = lc(esq), o = lc(obj);
  if (e === 'sys' || e === 'information_schema') return true;
  if (/^(sysjobs|sysjobhistory|sysjobschedules|sysschedules|sysjobactivity|sysjobsteps|syscategories|sysjobservers|syssessions|sysdiagrams|sysmail_)/.test(o)) return true;
  if (/^(sp_start_job|sp_stop_job|sp_update_job|sp_add_job|sp_send_dbmail|sp_executesql|sp_who|sp_help)/.test(o)) return true;
  if (/^xp_/.test(o)) return true;
  return false;
}

/* ── Extracción ESTRUCTURADA de referencias desde el T-SQL de un paso ────────── */
function parseRefs(comando, stepBd, subsystem, synMap) {
  const out = [];
  const sub = subsystem || '';
  if (/^SSIS$/i.test(sub) || /dtexec|ISServerExec|\.dtsx/i.test(comando || '')) {
    const mS = /\/SERVER\s+"?([^"\s\/]+)"?/i.exec(comando || '')
            || /(?:^|\s)-S\s+"?([^"\s\/]+)"?/i.exec(comando || '');
    let srvS = null;
    if (mS) { const cand = mS[1].replace(/[\[\]"]/g, '');
      if (/[A-Za-z]/.test(cand) && !/^[\\\-]/.test(cand) && !/^\$|\$\(/.test(cand)) srvS = cand; }
    const mP = /\/(?:ISSERVER|PACKAGE|FILE)\s+"?([^"\s]+\.dtsx|[^"\s]+)"?/i.exec(comando || '')
            || /([^"\s\\\/]+\.dtsx)/i.exec(comando || '');
    const pkg = mP ? mP[1].split(/[\\\/]/).pop() : null;
    out.push({ tipo_ref: 'SSIS', servidor: srvS, bd: null, esquema: null, objeto: pkg ? 'SSIS: ' + pkg : '(paquete SSIS)', nivel: 1 });
  }
  if (!comando) { return dedupRefs(out); }
  /* USE <db> cambia el contexto: los objetos de 2 partes que siguen viven en esa
     base, no en la del paso (ej. 'USE StudioF_Database; EXEC [Produccion].[sp_x]'). */
  const mUse = /\bUSE\s+\[?([A-Za-z0-9_$#@]+)\]?/i.exec(comando);
  if (mUse) stepBd = mUse[1];
  const reJob = /sp_start_job\s+(?:@job_name\s*=\s*)?N?'([^']+)'/gi;
  let mj; while ((mj = reJob.exec(comando)) !== null) {
    out.push({ tipo_ref: 'JOB', servidor: null, bd: null, esquema: null, objeto: mj[1], nivel: 1 });
    if (out.length > 400) break;
  }
  let mo;
  const reOQ = /OPENQUERY\s*\(\s*\[?([A-Za-z0-9_$.\\\-]+)\]?\s*,/gi;
  while ((mo = reOQ.exec(comando)) !== null) out.push({ tipo_ref: 'LINKED', servidor: mo[1], bd: null, esquema: null, objeto: '(openquery)', nivel: 1 });
  const reORW = /OPEN(?:ROWSET|DATASOURCE)\s*\(/gi;
  while ((mo = reORW.exec(comando)) !== null) out.push({ tipo_ref: 'REMOTO', servidor: null, bd: null, esquema: null, objeto: '(openrowset/datasource ad-hoc)', nivel: 1 });
  const reAt = /\bAT\s+\[([^\]\r\n]+)\]/gi;
  while ((mo = reAt.exec(comando)) !== null) out.push({ tipo_ref: 'LINKED', servidor: mo[1], bd: null, esquema: null, objeto: '(exec at)', nivel: 1 });
  const reRep = /-(Publisher|Subscriber|Distributor)\s+\[?([A-Za-z0-9_$\\.\-]+)\]?/gi;
  let mr; while ((mr = reRep.exec(comando)) !== null)
    out.push({ tipo_ref: 'LINKED', servidor: mr[2], bd: null, esquema: null, objeto: '(replicación ' + mr[1].toLowerCase() + ')', nivel: 1 });
  const PART = '(?:\\[[^\\]]+\\]|[A-Za-z0-9_#$@]+)';
  const re = new RegExp('\\b(FROM|JOIN|UPDATE|INSERT\\s+INTO|INSERT|DELETE\\s+FROM|DELETE|MERGE(?:\\s+INTO)?|EXEC(?:UTE)?)\\s+(' + PART + '(?:\\.' + PART + '){0,3})', 'gi');
  let m;
  const splitObj = s => { const r = []; let cur = '', inB = false;
    for (const ch of s) { if (ch === '[') { inB = true; continue; } if (ch === ']') { inB = false; continue; }
      if (ch === '.' && !inB) { r.push(cur); cur = ''; continue; } cur += ch; }
    r.push(cur); return r.filter(p => p.length); };
  const malId = s => !s || /^\d+$/.test(s) || !/[A-Za-z_]/.test(s);
  while ((m = re.exec(comando)) !== null) {
    const parts = splitObj(m[2]);
    if (!parts.length || parts[parts.length - 1].startsWith('#')) continue;
    if (parts.length >= 4) {
      const srv = parts[0], bd = parts[1], esq = parts[2] || 'dbo', o = parts.slice(3).join('.');
      if (!malId(o) && !esSistema(esq, o))
        out.push({ tipo_ref: 'LINKED', servidor: srv, bd: bd, esquema: esq, objeto: o, nivel: 1 });
    } else if (parts.length === 3) {
      if (!malId(parts[2]) && !malId(parts[0]) && !esSistema(parts[1], parts[2]))
        out.push({ tipo_ref: 'OBJETO', servidor: null, bd: parts[0], esquema: parts[1], objeto: parts[2], nivel: 1 });
    } else if (parts.length === 2) {
      if (!malId(parts[1]) && !esSistema(parts[0], parts[1]))
        out.push({ tipo_ref: 'OBJETO', servidor: null, bd: stepBd || null, esquema: parts[0], objeto: parts[1], nivel: 1 });
    }
    if (out.length > 400) break;
  }
  if (synMap && synMap.size) {
    for (const r of out.slice()) {
      if (r.tipo_ref !== 'OBJETO' || !r.objeto) continue;
      const cand = [ (r.bd ? lc(r.bd) + '.' : '') + lc(r.esquema) + '.' + lc(r.objeto),
                     lc(r.esquema) + '.' + lc(r.objeto), lc(r.objeto) ];
      for (const k of cand) { const d = synMap.get(k);
        if (d && d.server) { out.push({ tipo_ref: 'LINKED', servidor: d.server, bd: d.bd, esquema: d.esquema, objeto: d.objeto, nivel: 1, desde: 'sinónimo ' + r.objeto }); break; } }
    }
  }
  return dedupRefs(out);
}
function dedupRefs(out) {
  const seen = new Set(); const uniq = [];
  for (const r of out) {
    const k = [r.tipo_ref, lc(r.servidor), lc(r.bd), lc(r.esquema), lc(r.objeto)].join('|');
    if (seen.has(k)) continue; seen.add(k); uniq.push(r);
  }
  return uniq;
}

/* ── Registro del endpoint ──────────────────────────────────────────────────── */
function registerRoadmapData(app, deps) {
  const { INSTANCES, getPool, sql, QUERY_TIMEOUT_MS, log, fs, path, __dir } = deps;

  /* alias: fijos + resolver_alias.json opcional */
  let ALIAS = { ...ALIAS_FIJOS };
  try {
    const p = path.join(__dir, 'resolver_alias.json');
    if (fs.existsSync(p)) Object.assign(ALIAS, JSON.parse(fs.readFileSync(p, 'utf8')));
  } catch (e) { log && log('warn', 'resolver_alias.json:', e.message); }

  function resolverInst(origInst, srv, linkedDefs) {
    if (!srv) return null;
    const def = (linkedDefs || []).find(d => lc(d.linked_server) === lc(srv));
    const ds = def ? def.data_source : '';
    const candidatos = [ds, srv].filter(Boolean);
    for (const c of candidatos) { const a = ALIAS[normSrv(c)] || ALIAS[hostOf(c)]; if (a) return a; }
    for (const c of candidatos) {
      let hit = INSTANCES.find(i => normSrv(i.server) === normSrv(c));
      if (!hit) hit = INSTANCES.find(i => hostOf(i.server) && hostOf(i.server) === hostOf(c));
      if (hit) return hit.name;
    }
    for (const c of candidatos) {
      const hit = INSTANCES.find(i => lc(i.name) === lc(c) || hostOf(i.name) === hostOf(c));
      if (hit) return hit.name;
    }
    return null;
  }

  app.get('/roadmap/data', async (req, res) => {
    const started = Date.now();
    const dias = Math.min(90, Math.max(1, parseInt(req.query.dias || '7', 10)));
    const maxNivel = Math.min(8, Math.max(5, parseInt(req.query.nivel || '5', 10)));   // ≥5: los linked suelen estar varios SP/vistas adentro
    const deps = req.query.deps !== '0';
    const hoy = new Date();
    const desdeD = new Date(hoy.getTime() - dias * 864e5);
    const desdeInt = desdeD.getFullYear() * 10000 + (desdeD.getMonth() + 1) * 100 + desdeD.getDate();

    const instancias = [], jobs = [], pasos = [], horarios = [], historial = [], referencias = [], linked = [], errores = [], corriendo = [], job_recursos = [];
    const modDiag = {};

    const INST_CAP = Math.max(150000, QUERY_TIMEOUT_MS * 3);
    const conTope = (p, label) => { let to; return Promise.race([
      Promise.resolve(p).finally(() => clearTimeout(to)),
      new Promise((_, rej) => { to = setTimeout(() => rej(new Error('tiempo de espera agotado (' + label + ')')), INST_CAP); })]); };

    /* ===== Métricas de recursos desde DPA (una sola lectura al repositorio) ===== */
    const dpaByInst = {};   // normSrv(INSTANCE_NAME) -> {cpu_os,cpu_sql,mem_pct,ple,read_lat,write_lat,d}
    const dpaByIp = {};     // ip -> idem
    const dpaList = [];     // TODAS las instancias que DPA monitorea (con métricas)
    try {
      const dpaHost = INSTANCES.find(i => hostOf(i.server) === 'coclomssqlpr1' || hostOf(i.name) === 'coclomssqlpr1' || lc(i.name) === 'pruebas');
      if (dpaHost) {
        const dpool = await getPool(dpaHost);
        const rMap = await dpool.request().query(Q_DPA_MAP);
        const ids = (rMap.recordset || []).map(r => +r.ID).filter(n => Number.isInteger(n) && n > 0);
        const namesCsv = Object.keys(DPA_METRIC_NAMES).map(n => `'${n.replace(/'/g, "''")}'`).join(',');
        // Se resuelve cada métrica por NOMBRE en CON_METRICS_NAMES_<id> (el id varía por instancia)
        const union = ids.map(id => `SELECT ${id} AS dpa_id, n.NAME AS metrica, CAST(m.V_AVG AS float) AS v, m.D AS d
  FROM ${DPA_DB}.ignite.CON_METRICS_TEN_MINUTE_${id} m
  JOIN ${DPA_DB}.ignite.CON_METRICS_NAMES_${id} n ON n.ID = m.METRICS_ID
  JOIN (SELECT m2.METRICS_ID, MAX(m2.D) mx
        FROM ${DPA_DB}.ignite.CON_METRICS_TEN_MINUTE_${id} m2
        JOIN ${DPA_DB}.ignite.CON_METRICS_NAMES_${id} n2 ON n2.ID = m2.METRICS_ID
        WHERE n2.NAME IN (${namesCsv}) AND m2.D >= DATEADD(hour, -12, GETDATE())
        GROUP BY m2.METRICS_ID) l ON l.METRICS_ID = m.METRICS_ID AND l.mx = m.D
  WHERE n.NAME IN (${namesCsv})`).join('\nUNION ALL\n');
        const met = {};   // dpa_id -> { <clave>: valor, _d }
        if (union) {
          const rMet = await dpool.request().query('SET NOCOUNT ON;\n' + union);
          (rMet.recordset || []).forEach(r => {
            const k = DPA_METRIC_NAMES[r.metrica]; if (!k) return;
            const o = met[r.dpa_id] || (met[r.dpa_id] = {}); o[k] = r.v != null ? +r.v : null; o._d = r.d;
          });
        }
        (rMap.recordset || []).forEach(r => {
          const m = met[+r.ID]; if (!m) return;
          const rec = { d: m._d || null, cpu_os: m.cpu_os != null ? m.cpu_os : null, cpu_sql: m.cpu_sql != null ? m.cpu_sql : null, mem_pct: m.mem_pct != null ? m.mem_pct : null, ple: m.ple != null ? m.ple : null, read_lat: m.read_lat != null ? m.read_lat : null, write_lat: m.write_lat != null ? m.write_lat : null };
          if (r.INSTANCE_NAME) dpaByInst[normSrv(r.INSTANCE_NAME)] = rec;
          if (r.IP_ADDRESS) dpaByIp[String(r.IP_ADDRESS).trim()] = rec;
          dpaList.push(Object.assign({ name: r.INSTANCE_NAME || r.NAME, ip: String(r.IP_ADDRESS || '').trim() || null }, rec));
        });
        log && log('info', `DPA: métricas de recursos de ${Object.keys(dpaByInst).length} instancia(s)`);
      } else {
        log && log('info', 'DPA: no se encontró la instancia host (COCLOMSSQLPR1) en INSTANCES');
      }
    } catch (e) { log && log('warn', 'DPA métricas: ' + e.message); }

    await Promise.all(INSTANCES.map(inst => conTope((async () => {
      try {
        const pool = await getPool(inst);
        const q = () => { const r = pool.request(); r.timeout = Math.max(QUERY_TIMEOUT_MS, 90000); return r; };
        const [rInfo, rAgent, rJobs, rSteps, rSched, rHist, rLinked, rSyn, rDbs, rRun, rSrvRes, rJobRes] = await Promise.all([
          q().query(Q_INFO).catch(() => ({ recordset: [] })),
          q().query(Q_AGENT).catch(() => ({ recordset: [] })),
          q().query(Q_JOBS),
          q().query(Q_STEPS),
          q().query(Q_SCHED).catch(() => ({ recordset: [] })),
          (() => { const r = q(); r.input('desde', sql.Int, desdeInt); return r.query(Q_HIST).catch(() => ({ recordset: [] })); })(),
          q().query(Q_LINKED).catch(() => ({ recordset: [] })),
          q().query(Q_SYN).catch(() => ({ recordset: [] })),
          q().query(Q_DBS).catch(() => ({ recordset: [] })),
          q().query(Q_RUNNING).catch(() => ({ recordset: [] })),
          q().query(Q_SRV_RES).catch(() => ({ recordset: [] })),   // (B) recursos de instancia
          q().query(Q_JOB_RES).catch(() => ({ recordset: [] })),   // (A) recursos en vivo por job
        ]);

        const info = rInfo.recordset[0] || {};
        const nombre = info.instancia || inst.name;
        const synMap = new Map();
        (rSyn.recordset || []).forEach(s => {
          const parts = String(s.base || '').replace(/[\[\]]/g, '').split('.').filter(Boolean);
          if (parts.length < 4) return;
          const d = { server: parts[0], bd: parts[1], esquema: parts[2], objeto: parts.slice(3).join('.') };
          synMap.set(lc(s.bd) + '.' + lc(s.esquema) + '.' + lc(s.nombre), d);
          synMap.set(lc(s.esquema) + '.' + lc(s.nombre), d);
          synMap.set(lc(s.nombre), d);
        });
        const resSrv = (rSrvRes.recordset && rSrvRes.recordset[0]) || {};
        const dpaRec = dpaByInst[normSrv(nombre)] || dpaByInst[normSrv(inst.server)]
          || dpaByIp[String(info.ip || '').trim()] || dpaByIp[String(inst.server || '').trim()] || null;
        instancias.push({
          instancia: nombre, _cfg: inst.name, server: inst.server, ip: info.ip || null,
          recursos_dpa: dpaRec,   // métricas DPA (null si DPA no monitorea esta instancia)
          _dbs: (rDbs.recordset || []).map(x => x.name),
          utc_offset_min: info.utc_offset_min != null ? info.utc_offset_min : null,
          version: info.version || '', edicion: info.edicion || '',
          estado_agente: (rAgent.recordset[0] || {}).estado_agente || '—',
          /* (B) recursos de la instancia (null si no hay VIEW SERVER STATE) */
          cpu_sql: resSrv.cpu_sql != null ? +resSrv.cpu_sql : null,
          cpu_otros: resSrv.cpu_otros != null ? +resSrv.cpu_otros : null,
          mem_sql_mb: resSrv.mem_sql_mb != null ? +resSrv.mem_sql_mb : null,
          mem_server_mb: resSrv.mem_server_mb != null ? +resSrv.mem_server_mb : null,
        });

        /* (A) consumo por job de su última ejecución medida (del muestreador) */
        (rJobRes.recordset || []).forEach(x => job_recursos.push({
          instancia: nombre, job_id: x.job_id,
          cpu_ms: x.cpu_ms != null ? Number(x.cpu_ms) : null,
          mem_kb: x.mem_kb != null ? Number(x.mem_kb) : null,
          lecturas: x.lecturas != null ? Number(x.lecturas) : null,
          escrituras: x.escrituras != null ? Number(x.escrituras) : null,
          run_start: x.run_start || null,
        }));

        const linkedDefs = rLinked.recordset || [];
        linkedDefs.forEach(l => linked.push({
          instancia: nombre, linked_server: l.linked_server, data_source: l.data_source,
          instancia_destino: resolverInst(nombre, l.linked_server, linkedDefs),
        }));

        rJobs.recordset.forEach(j => jobs.push({
          instancia: nombre, job_id: j.job_id, job: j.job,
          habilitado: j.habilitado ? 1 : 0, categoria: j.categoria, propietario: j.propietario, descripcion: j.descripcion,
        }));

        /* jobs corriendo AHORA (aunque arrancaron antes del día): el visor los usa
           en "En vivo" para marcarlos como en ejecución en este momento.          */
        (rRun.recordset || []).forEach(r => corriendo.push({
          instancia: nombre, job_id: r.job_id,
          inicio: r.inicio ? new Date(r.inicio).toISOString() : null,
        }));

        /* ── CARGA DE DEFINICIONES BAJO DEMANDA (solo SP/vistas que los jobs llaman)
              defCache: clave bd.esq.obj (o esq.obj) -> {bd,esquema,nombre,def}; los
              nombres que NO son módulos se marcan como 'miss' para no re-consultar. */
        const defCache = new Map();
        let defsCargados = 0, defQueryErr = null, filasNull = 0;
        async function ensureDefs(items) {
          const needByBd = new Map();   // bd -> Map(lcNombre -> nombreOriginal)
          for (const it of items) {
            if (!it.bd) continue;
            const kFull = lc(it.bd) + '.' + lc(it.esquema) + '.' + lc(it.objeto);
            const kShort = lc(it.esquema) + '.' + lc(it.objeto);
            const kMiss = 'miss:' + lc(it.bd) + '.' + lc(it.objeto);
            if (defCache.has(kFull) || defCache.has(kShort) || defCache.has(kMiss)) continue;
            if (!needByBd.has(it.bd)) needByBd.set(it.bd, new Map());
            needByBd.get(it.bd).set(lc(it.objeto), it.objeto);
          }
          for (const [bd, namesMap] of needByBd) {
            const names = [...namesMap.values()];
            for (let i = 0; i < names.length; i += 400) {
              const chunk = names.slice(i, i + 400);
              const list = chunk.map(n => "N'" + String(n).replace(/'/g, "''") + "'").join(',');
              const txt = `SET NOCOUNT ON;
                SELECT s.name AS esquema, o.name AS nombre, o.type AS tipo, m.definition AS def
                FROM ${qn(bd)}.sys.sql_modules m
                JOIN ${qn(bd)}.sys.objects  o ON o.object_id = m.object_id
                JOIN ${qn(bd)}.sys.schemas  s ON s.schema_id = o.schema_id
                WHERE o.name IN (${list})`;
              const req = pool.request();   // consulta chica: el timeout normal basta
              const r = await req.query(txt).catch(e => { defQueryErr = e.message; return { recordset: [] }; });
              const vistos = new Set();
              (r.recordset || []).forEach(mm => {
                vistos.add(lc(mm.nombre));
                if (!mm.def) { filasNull++; return; }
                if (mm.def.length > 400000) return;   // omite módulos gigantes
                const v = { bd, esquema: mm.esquema, nombre: mm.nombre, def: mm.def };
                defCache.set(lc(bd) + '.' + lc(mm.esquema) + '.' + lc(mm.nombre), v);
                const kS = lc(mm.esquema) + '.' + lc(mm.nombre);
                if (!defCache.has(kS)) defCache.set(kS, v);
                defsCargados++;
              });
              /* marcar como miss los nombres pedidos que no son módulos (tablas, etc.) */
              chunk.forEach(n => { if (!vistos.has(lc(n))) defCache.set('miss:' + lc(bd) + '.' + lc(n), true); });
            }
          }
        }
        const getDef = (bd, esq, obj) =>
          defCache.get(lc(bd || '') + '.' + lc(esq) + '.' + lc(obj)) || defCache.get(lc(esq) + '.' + lc(obj)) || null;

        /* Camina dependencias BAJO DEMANDA: por niveles, cargando solo lo necesario */
        const WALK_CAP = 4000;   // tope de objetos distintos por paso (seguridad)
        async function walkDepsLazy(refs1, stepBd) {
          const extra = [], seen = new Set();
          let frontier = refs1.filter(r => r.tipo_ref === 'OBJETO')
            .map(r => ({ bd: r.bd || stepBd, esquema: r.esquema, objeto: r.objeto, nivel: 1 }));
          /* se procesa el nivel ACTUAL (incluido el último) y se desciende hasta maxNivel */
          while (frontier.length && seen.size < WALK_CAP) {
            await ensureDefs(frontier);
            const next = [];
            for (const f of frontier) {
              const key = lc(f.bd || '') + '.' + lc(f.esquema) + '.' + lc(f.objeto);
              if (seen.has(key)) continue; seen.add(key);
              const mod = getDef(f.bd, f.esquema, f.objeto);
              if (!mod) continue;
              const desde = mod.bd + '.' + mod.esquema + '.' + mod.nombre;
              parseRefs(mod.def, mod.bd, 'TSQL', synMap).forEach(r => {
                extra.push({ ...r, nivel: f.nivel + 1, desde, via: 'dependencia' });
                if (r.tipo_ref === 'OBJETO' && (f.nivel + 1) < maxNivel)
                  next.push({ bd: r.bd || mod.bd, esquema: r.esquema, objeto: r.objeto, nivel: f.nivel + 1 });
              });
            }
            frontier = next;
          }
          return extra;
        }

        const pushRef = (s, r) => {
          let dest;
          if (r.tipo_ref === 'LINKED') dest = resolverInst(nombre, r.servidor, linkedDefs) || (r.servidor ? null : nombre);
          else if (r.tipo_ref === 'SSIS' || r.tipo_ref === 'JOB') dest = r.servidor ? (resolverInst(nombre, r.servidor, linkedDefs) || null) : nombre;
          else if (r.tipo_ref === 'REMOTO') dest = null;
          else dest = nombre;
          referencias.push({
            instancia: nombre, job_id: s.job_id, step_id: s.step_id,
            tipo_ref: r.tipo_ref, servidor: r.servidor || null,
            bd: r.bd || null, esquema: r.esquema || null, objeto: r.objeto || null,
            tipo_objeto: null, instancia_destino: dest, nivel: r.nivel || 1,
            desde: r.desde || null, via: r.via || null,
          });
        };

        for (const s of rSteps.recordset) {
          pasos.push({
            instancia: nombre, job_id: s.job_id, step_id: s.step_id, paso: s.paso, subsystem: s.subsystem,
            comando: s.comando, bd: s.bd, proxy: s.proxy, archivo_salida: s.archivo_salida,
            on_success_action: s.on_success_action, on_success_step_id: s.on_success_step_id,
            on_fail_action: s.on_fail_action, on_fail_step_id: s.on_fail_step_id,
            retry_attempts: s.retry_attempts, retry_interval: s.retry_interval,
          });
          const refs1 = parseRefs(s.comando, s.bd, s.subsystem, synMap);
          refs1.forEach(r => pushRef(s, r));
          if (deps) {
            try { (await walkDepsLazy(refs1, s.bd)).forEach(r => pushRef(s, r)); }
            catch (e) { log && log('warn', `/roadmap/data ${nombre} deps paso ${s.job_id}/${s.step_id}: ${e.message}`); }
          }
        }

        modDiag[nombre] = { defs_cargados: defsCargados, def_null: filasNull, error_defs: defQueryErr };

        rSched.recordset.forEach(s => horarios.push({ instancia: nombre, job_id: s.job_id, ...s, habilitado: s.habilitado ? 1 : 0 }));

        rHist.recordset.forEach(h => historial.push({
          instancia: nombre, job_id: h.job_id, step_id: h.step_id,
          inicio: histInicioISO(h.run_date, h.run_time), dur_s: durToSec(h.run_duration),
          run_status: h.run_status, mensaje: h.mensaje,
        }));
      } catch (e) {
        errores.push({ instancia: inst.name, error: e.message });
        log && log('error', `/roadmap/data ${inst.name}: ${e.message}`);
      }
    })(), inst.name).catch(e => {
      errores.push({ instancia: inst.name, error: e.message });
      log && log('error', `/roadmap/data ${inst.name} (tope): ${e.message}`);
    })));

    /* ── Normalizar destinos al NOMBRE REPORTADO del nodo ─────────────────────── */
    const repMap = new Map();
    instancias.forEach(i => {
      const rep = i.instancia;
      [i.instancia, i._cfg, i.server, i.ip].forEach(k => { if (k) { repMap.set(lc(k), rep); repMap.set(normSrv(k), rep); } });
      [i.server, i.ip].forEach(k => { if (k && !/\\/.test(String(k))) repMap.set(hostOf(k), rep); });
    });
    const aRep = d => { if (!d) return d; return repMap.get(lc(d)) || repMap.get(normSrv(d)) || repMap.get(hostOf(d)) || d; };
    linked.forEach(l => {
      if (l.instancia_destino) { l.instancia_destino = aRep(l.instancia_destino); return; }
      const byds = aRep(l.data_source) , byls = aRep(l.linked_server);
      if (byds && lc(byds) !== lc(l.data_source || '')) l.instancia_destino = byds;
      else if (byls && lc(byls) !== lc(l.linked_server || '')) l.instancia_destino = byls;
    });
    const lkIdx = new Map();
    linked.forEach(l => {
      if (!l.instancia_destino) return;
      const inst = lc(l.instancia);
      [l.linked_server, l.data_source].forEach(k => {
        if (!k) return;
        [lc(k), normSrv(k), hostOf(k)].forEach(kk => { if (kk) lkIdx.set(inst + '|' + kk, l.instancia_destino); });
      });
    });
    const porLinked = (inst, srv) => {
      if (!srv) return null;
      const i = lc(inst);
      return lkIdx.get(i + '|' + lc(srv)) || lkIdx.get(i + '|' + normSrv(srv)) || lkIdx.get(i + '|' + hostOf(srv)) || null;
    };
    referencias.forEach(r => {
      if (r.instancia_destino) { r.instancia_destino = aRep(r.instancia_destino); return; }
      if (r.servidor) {
        const dd = aRep(r.servidor);
        if (dd && lc(dd) !== lc(r.servidor)) { r.instancia_destino = dd; return; }
        const dl = porLinked(r.instancia, r.servidor);
        if (dl) r.instancia_destino = dl;
      }
    });
    /* ── Resolver por BASE REMOTA: si una referencia toca una base que vive SOLO
          en otra instancia (ej. C8/DESCARGA_PLM viven en COTAMPA), es un cruce
          hacia esa instancia aunque la referencia no traiga la IP/linked.
          Solo cuando el nombre de base es ÚNICO de una instancia (sin ambigüedad). */
    const dbHost = new Map();   // lc(base) -> Set(nombres de instancia que la alojan)
    instancias.forEach(i => (i._dbs || []).forEach(d => {
      const k = lc(d); if (!dbHost.has(k)) dbHost.set(k, new Set()); dbHost.get(k).add(i.instancia);
    }));
    referencias.forEach(r => {
      if (!r.bd) return;
      const hosts = dbHost.get(lc(r.bd));
      if (!hosts || hosts.size !== 1) return;                 // desconocida o ambigua -> no tocar
      const host = [...hosts][0];
      if (lc(host) === lc(r.instancia)) return;               // la base es local -> ok
      if (!r.instancia_destino || lc(r.instancia_destino) === lc(r.instancia)) {
        r.instancia_destino = host;                           // la base vive solo en otra instancia
        if (!r.via) r.via = 'base-remota';
      }
    });

    instancias.forEach(i => { delete i._cfg; delete i._dbs; });

    /* ── Modo diagnóstico: /roadmap/data?debug=1 ───────────────────────────────── */
    if (req.query.debug === '1') {
      const esCruce = r => ['LINKED', 'SSIS', 'JOB', 'REMOTO'].includes(r.tipo_ref);
      const sinDest = referencias.filter(r => esCruce(r) && !r.instancia_destino);
      const conteo = {};
      referencias.forEach(r => {
        if (r.instancia_destino && lc(r.instancia_destino) !== lc(r.instancia)) {
          const k = r.instancia + ' -> ' + r.instancia_destino;
          conteo[k] = (conteo[k] || 0) + 1;
        }
      });
      const porInst = {};
      instancias.forEach(i => {
        const md = modDiag[i.instancia] || {};
        porInst[i.instancia] = {
          server: i.server, ip: i.ip, version: i.version || '',
          defs_cargados: md.defs_cargados || 0, def_null: md.def_null || 0, error_defs: md.error_defs || null,
          refs_total: 0, refs_niv1: 0, refs_niv2plus: 0, refs_linked: 0, refs_sin_dest: 0,
        };
      });
      referencias.forEach(r => {
        const p = porInst[r.instancia]; if (!p) return;
        p.refs_total++;
        if ((r.nivel || 1) >= 2) p.refs_niv2plus++; else p.refs_niv1++;
        if (r.tipo_ref === 'LINKED') p.refs_linked++;
        if (['LINKED', 'SSIS', 'JOB', 'REMOTO'].includes(r.tipo_ref) && !r.instancia_destino) p.refs_sin_dest++;
      });
      return res.json({
        generado: new Date().toISOString(),
        resumen_por_instancia: porInst,
        linked: linked.map(l => ({ instancia: l.instancia, linked_server: l.linked_server, data_source: l.data_source, destino: l.instancia_destino || null })),
        refs_sin_destino: sinDest.map(r => ({ instancia: r.instancia, tipo: r.tipo_ref, servidor: r.servidor, bd: r.bd, objeto: r.objeto, nivel: r.nivel, via: r.via, desde: r.desde })),
        cruces_resueltos: conteo,
        errores,
      });
    }

    const payload = {
      generado: new Date().toISOString(),
      parametros: { dias_historia: dias, max_nivel: maxNivel, instancias: INSTANCES.map(i => i.name) },
      instancias, jobs, pasos, horarios, historial, referencias, linked, errores, corriendo, job_recursos,
      dpa_recursos: dpaList,
    };
    log && log('info', `/roadmap/data -> ${jobs.length} jobs, ${referencias.length} refs, ${Date.now() - started} ms`);
    res.json(payload);
  });

  /* ── Top consumidores por instancia (desde DPA, bajo demanda) ───────────────
     Qué está cargando una instancia: ranking por job del Agent, por programa y
     por consulta SQL, usando el tiempo de carga (TIMESECS) de DPA.             */
  app.get('/roadmap/dpa-top', async (req, res) => {
    try {
      const inst = String(req.query.inst || '').trim();
      if (!inst) return res.status(400).json({ ok: false, msg: 'falta instancia' });
      let horas = parseInt(req.query.horas || '6', 10);
      if (!Number.isFinite(horas)) horas = 6;
      horas = Math.min(720, Math.max(1, horas));
      const top = Math.min(50, Math.max(5, parseInt(req.query.top || '20', 10) || 20));

      const dpaHost = INSTANCES.find(i => hostOf(i.server) === 'coclomssqlpr1' || hostOf(i.name) === 'coclomssqlpr1' || lc(i.name) === 'pruebas');
      if (!dpaHost) return res.json({ ok: false, msg: 'No se encontró la instancia host de DPA (COCLOMSSQLPR1).' });
      const pool = await getPool(dpaHost);

      const rMap = await pool.request().query(Q_DPA_MAP);
      const want = normSrv(inst);
      let row = (rMap.recordset || []).find(r => normSrv(r.INSTANCE_NAME) === want || normSrv(r.NAME) === want);
      if (!row) {
        const appInst = INSTANCES.find(i => normSrv(i.name) === want || normSrv(i.server) === want);
        if (appInst) row = (rMap.recordset || []).find(r => String(r.IP_ADDRESS || '').trim() === String(appInst.ip || appInst.server || '').trim());
      }
      if (!row) return res.json({ ok: false, msg: `DPA no monitorea la instancia "${inst}".` });
      const id = +row.ID;

      const desde = new Date(Date.now() - horas * 3600 * 1000);
      const r = () => { const q = pool.request(); q.input('desde', sql.DateTime, desde); q.input('top', sql.Int, top); return q; };

      const qJobs = `SELECT TOP (@top) pr.NAME AS program, CAST(SUM(p.TIMESECS) AS float) AS secs
        FROM ${DPA_DB}.ignite.CON_PROGRAM_TEN_MINUTE_${id} p
        JOIN ${DPA_DB}.ignite.CONPR_${id} pr ON pr.ID = p.PROGRAMID
        WHERE p.DATEHOUR >= @desde AND pr.NAME LIKE 'SQLAgent - TSQL JobStep (Job 0x%'
        GROUP BY pr.NAME ORDER BY secs DESC;`;
      const qProg = `SELECT TOP (@top) pr.NAME AS program, CAST(SUM(p.TIMESECS) AS float) AS secs
        FROM ${DPA_DB}.ignite.CON_PROGRAM_TEN_MINUTE_${id} p
        JOIN ${DPA_DB}.ignite.CONPR_${id} pr ON pr.ID = p.PROGRAMID
        WHERE p.DATEHOUR >= @desde
        GROUP BY pr.NAME ORDER BY secs DESC;`;
      const qSql = `SELECT TOP (@top) s.SQLHASH AS hash,
          CAST(SUM(s.TIMESECS) AS float) AS secs, CAST(SUM(s.BLEESECS) AS float) AS bloqueo,
          (SELECT TOP 1 t.ST FROM ${DPA_DB}.ignite.CONST_${id} t WHERE t.H = s.SQLHASH ORDER BY t.P) AS texto
        FROM ${DPA_DB}.ignite.CON_SQL_TEN_MINUTE_${id} s
        WHERE s.DATEHOUR >= @desde
        GROUP BY s.SQLHASH ORDER BY secs DESC;`;

      const [rJobs, rProg, rSql] = await Promise.all([
        r().query(qJobs).catch(() => ({ recordset: [] })),
        r().query(qProg).catch(() => ({ recordset: [] })),
        r().query(qSql).catch(() => ({ recordset: [] })),
      ]);

      const parseGuid = name => {
        const m = /Job 0x([0-9A-Fa-f]{32})/.exec(name || ''); if (!m) return null;
        const b = m[1].match(/.{2}/g);
        return [b[3] + b[2] + b[1] + b[0], b[5] + b[4], b[7] + b[6], b[8] + b[9], b.slice(10).join('')].join('-').toLowerCase();
      };
      res.json({
        ok: true, instancia: inst, dpa_id: id, horas, desde: desde.toISOString(),
        jobs: (rJobs.recordset || []).map(x => ({ program: x.program, guid: parseGuid(x.program), secs: Math.round(x.secs) })),
        programas: (rProg.recordset || []).map(x => ({ program: x.program, secs: Math.round(x.secs) })),
        consultas: (rSql.recordset || []).map(x => ({ hash: String(x.hash), secs: Math.round(x.secs), bloqueo: Math.round(x.bloqueo || 0), texto: (x.texto || '').replace(/\s+/g, ' ').trim().slice(0, 300) })),
      });
    } catch (e) {
      log && log('error', 'dpa-top:', e.message);
      res.status(500).json({ ok: false, msg: e.message });
    }
  });
}

module.exports = { registerRoadmapData, parseRefs };