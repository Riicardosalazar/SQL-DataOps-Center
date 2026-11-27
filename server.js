/* ============================================================================
   SQL Permissions Manager - Backend API (v2)
   Dependencias (ya instaladas, no requiere internet):
     express  mssql  cors  dotenv  msnodesqlv8
   ----------------------------------------------------------------------------
   Mejoras vs v1:
     - Connection pools persistentes por instancia (no se reabren en cada GET)
     - Consulta paralela de BDs con limite de concurrencia configurable
     - Separacion query servidor (1 vez) / query BD (por cada BD) -> sin
       duplicar logins de servidor
     - Variable de tabla @sessions: una sola lectura de dm_exec_sessions
       en lugar de subquery N+1
     - Cache en memoria con TTL (?nocache=1 para forzar refresh)
     - Errores por BD se incluyen en la respuesta, no solo en consola
     - Timeout por BD para no bloquear cuando una esta cargada
     - Warmup opcional de pools al arrancar
     - Endpoints nuevos: /metrics, /cache (DELETE para invalidar)
     - Graceful shutdown (SIGINT / SIGTERM)
     - Logger con niveles
   ============================================================================ */

require('dotenv').config();
const express = require('express');
const sql     = require('mssql');
const cors    = require('cors');
const path    = require('path');

/* ── Config ──────────────────────────────────────────────────────────────── */
const PORT              = Number(process.env.PORT) || 3000;
const CACHE_TTL_MS      = Number(process.env.CACHE_TTL_SEC || 60) * 1000;
const DB_CONCURRENCY    = Math.max(1, Number(process.env.DB_CONCURRENCY)    || 4);
const QUERY_TIMEOUT_MS  = Number(process.env.QUERY_TIMEOUT_MS)  || 30000;
/* Timeout especial para el conteo "por año" (JOINs sobre tablas enormes).
   Configurable en .env como PORANIO_TIMEOUT_MS; default 10 minutos.        */
const PORANIO_TIMEOUT_MS = Number(process.env.PORANIO_TIMEOUT_MS) || 600000;
const CONNECT_TIMEOUT_MS= Number(process.env.CONNECT_TIMEOUT_MS)|| 15000;
/* Nodo que aloja la BD central HistoricoDBA. La app se conecta a esa
   instancia para leer el crecimiento. Debe coincidir con un "name" de
   INSTANCES. Default: NODO4.                                              */
const HISTORICO_INSTANCE = process.env.HISTORICO_INSTANCE || 'NODO4';
const HISTORICO_DB       = process.env.HISTORICO_DB || 'HistoricoDBA';
const WARMUP_ON_START   = String(process.env.WARMUP_ON_START ?? 'true').toLowerCase() === 'true';
const LOG_LEVEL_NAME    = (process.env.LOG_LEVEL || 'info').toLowerCase();

/* ── Logger sencillo con niveles ─────────────────────────────────────────── */
const LVL = { error:0, warn:1, info:2, debug:3 };
const LOG_LEVEL = LVL[LOG_LEVEL_NAME] ?? LVL.info;
const TAG = { error:'[ERR ]', warn:'[WARN]', info:'[INFO]', debug:'[DBG ]' };
function log(level, ...args) {
  if ((LVL[level] ?? 99) > LOG_LEVEL) return;
  const ts = new Date().toISOString().replace('T',' ').slice(0,19);
  console[level === 'debug' ? 'log' : level](`${ts} ${TAG[level]}`, ...args);
}

/* ── Leer instancias del .env ────────────────────────────────────────────── */
let INSTANCES = [];
try {
  INSTANCES = JSON.parse(process.env.INSTANCES || '[]');
  if (!Array.isArray(INSTANCES)) throw new Error('INSTANCES debe ser un array JSON');
} catch (e) {
  log('error', 'leyendo INSTANCES del .env:', e.message);
}

/* ── Mapa de relaciones de fecha ──────────────────────────────────────────
   Para tablas SIN columna de fecha propia, define de qué tabla relacionada
   sacar la fecha. Se carga desde fecha_relaciones.json (editable sin tocar
   el código). Estructura del archivo:
   {
     "UnoEE_studiof": {                         // BD (opcional; "*" = cualquiera)
       "dbo.t665_imp_log_detalle": {
         "joinTable":  "dbo.t664_imp_log_control",
         "joinLocal":  "f665_rowid",            // columna en la tabla base
         "joinRemote": "f664_rowid",            // columna en la tabla de fecha
         "dateColumn": "f664_fecha"             // columna de fecha en joinTable
       }
     }
   }
   La clave de BD "*" aplica a todas las BDs; una BD específica tiene prioridad. */
const fs   = require('fs');
let FECHA_RELACIONES = {};
try {
  const relPath = path.join(__dirname, 'fecha_relaciones.json');
  if (fs.existsSync(relPath)) {
    FECHA_RELACIONES = JSON.parse(fs.readFileSync(relPath, 'utf8'));
    const n = Object.values(FECHA_RELACIONES).reduce((s,o)=>s+Object.keys(o).length,0);
    log('info', `fecha_relaciones.json cargado: ${n} relación(es)`);
  }
} catch (e) {
  log('error', 'leyendo fecha_relaciones.json:', e.message);
}

/* ── Resolver SPID -> usuario de la aplicación (ej. Siesa UnoEE) ─────────────
   Config en resolver_usuario.json: por instancia (o "*") y por BD, indica la
   tabla de sesiones y qué columnas usar.                                      */
let RESOLVER_USUARIO = {};
try {
  const rpath = path.join(__dirname, 'resolver_usuario.json');
  if (fs.existsSync(rpath)) {
    RESOLVER_USUARIO = JSON.parse(fs.readFileSync(rpath, 'utf8'));
    const n = Object.values(RESOLVER_USUARIO).reduce((s,o)=>s+Object.keys(o).length,0);
    log('info', `resolver_usuario.json cargado: ${n} mapeo(s)`);
  }
} catch (e) { log('error', 'leyendo resolver_usuario.json:', e.message); }

const _qcol = c => '[' + String(c).replace(/[\[\]]/g,'') + ']';
/* Devuelve un mapa { spid: {usuario, host, db} } resolviendo SPIDs de sesión
   contra las tablas de sesiones configuradas para esa instancia.             */
async function resolverUsuariosApp(pool, instName, spids){
  const map = {};
  const ids = [...new Set((spids||[]).filter(n => Number.isInteger(n) && n > 0))];
  if (!ids.length) return map;
  const confs = [];
  for (const key of [instName, '*']) {
    const byDb = RESOLVER_USUARIO[key];
    if (byDb) for (const [db, c] of Object.entries(byDb)) if (db !== '_comentario') confs.push({ db, ...c });
  }
  if (!confs.length) return map;
  const idList = ids.join(',');
  for (const c of confs) {
    if (!c.tabla || !c.colSpid || !c.colUsuario) continue;
    try {
      const activo = c.colActivo ? `AND ${_qcol(c.colActivo)} IS NULL` : '';
      const hostSel = c.colHost ? `, ${_qcol(c.colHost)} AS host` : '';
      const q = `SET NOCOUNT ON; SELECT ${_qcol(c.colSpid)} AS spid, ${_qcol(c.colUsuario)} AS usuario ${hostSel}
                 FROM [${c.db}].${c.tabla} WITH (NOLOCK)
                 WHERE ${_qcol(c.colSpid)} IN (${idList}) ${activo};`;
      const r = await pool.request().query(q);
      r.recordset.forEach(row => {
        if (row.spid != null && !map[row.spid])
          map[row.spid] = { usuario: (row.usuario||'').toString().trim(), host: row.host||null, db: c.db };
      });
    } catch (e) { /* tabla inexistente / sin permiso: se omite esa config */ }
  }
  return map;
}

/* Busca la relación configurada para una tabla (BD específica o comodín "*") */
function buscarRelacionFecha(db, schema, table) {
  const key = `${schema}.${table}`;
  const porDb = FECHA_RELACIONES[db] || {};
  const porComodin = FECHA_RELACIONES['*'] || {};
  return porDb[key] || porComodin[key] || null;
}

/* ── Query: usuarios y permisos a NIVEL DE BASE DE DATOS ─────────────────── */
/*  Se ejecuta una vez por cada BD. La variable @sessions evita el           */
/*  subquery N+1 que tenia la version anterior.                              */
const PERMISOS_DB_SQL = `
SET NOCOUNT ON;

DECLARE @inst NVARCHAR(256) = @@SERVERNAME;
DECLARE @ip   NVARCHAR(50)  = (
  SELECT TOP 1 local_net_address FROM sys.dm_exec_connections
  WHERE local_net_address IS NOT NULL
);

DECLARE @sessions TABLE (
  login_name NVARCHAR(256) COLLATE DATABASE_DEFAULT PRIMARY KEY,
  last_login DATETIME
);
INSERT INTO @sessions(login_name, last_login)
SELECT login_name COLLATE DATABASE_DEFAULT, MAX(login_time)
FROM sys.dm_exec_sessions
WHERE login_name IS NOT NULL AND login_name <> ''
GROUP BY login_name;

/* ---- CTEs de normalizacion de collation ---------------------------------
   Se dividen los permisos por clase:
     class = 0 -> a nivel BD (existente)
     class = 1 -> a nivel objeto (tabla, vista, proc, funcion) o columna
     class = 3 -> a nivel esquema
------------------------------------------------------------------------- */
;WITH dp_n AS (
    SELECT
        principal_id, sid, is_fixed_role, create_date, type,
        name                COLLATE DATABASE_DEFAULT AS name,
        type_desc           COLLATE DATABASE_DEFAULT AS type_desc,
        default_schema_name COLLATE DATABASE_DEFAULT AS default_schema_name
    FROM sys.database_principals
),
sp_n AS (
    SELECT
        sid, principal_id, is_disabled, modify_date, type,
        name      COLLATE DATABASE_DEFAULT AS name,
        type_desc COLLATE DATABASE_DEFAULT AS type_desc
    FROM sys.server_principals
    WHERE type IN ('S','U','G')
),
perm_n AS (
    SELECT
        grantee_principal_id, class, state,
        permission_name COLLATE DATABASE_DEFAULT AS permission_name
    FROM sys.database_permissions
    WHERE class = 0
),
obj_perm_n AS (
    /* Permisos a nivel objeto (tabla/vista/proc/funcion) y columna     */
    SELECT
        perm.grantee_principal_id,
        perm.state,
        perm.permission_name COLLATE DATABASE_DEFAULT AS permission_name,
        (s.name + N'.' + o.name
           + CASE WHEN c.name IS NOT NULL THEN N'.' + c.name ELSE N'' END)
              COLLATE DATABASE_DEFAULT AS objeto,
        CASE o.type_desc
            WHEN 'USER_TABLE'                       THEN 'TABLA'
            WHEN 'VIEW'                             THEN 'VISTA'
            WHEN 'SQL_STORED_PROCEDURE'             THEN 'PROCEDIMIENTO'
            WHEN 'CLR_STORED_PROCEDURE'             THEN 'PROCEDIMIENTO'
            WHEN 'SQL_SCALAR_FUNCTION'              THEN 'FUNCION'
            WHEN 'SQL_INLINE_TABLE_VALUED_FUNCTION' THEN 'FUNCION'
            WHEN 'SQL_TABLE_VALUED_FUNCTION'        THEN 'FUNCION'
            WHEN 'CLR_SCALAR_FUNCTION'              THEN 'FUNCION'
            WHEN 'CLR_TABLE_VALUED_FUNCTION'        THEN 'FUNCION'
            WHEN 'AGGREGATE_FUNCTION'               THEN 'FUNCION'
            WHEN 'SYNONYM'                          THEN 'SINONIMO'
            ELSE o.type_desc
        END COLLATE DATABASE_DEFAULT AS tipoObjeto
    FROM sys.database_permissions perm
    INNER JOIN sys.objects o ON o.object_id = perm.major_id
    INNER JOIN sys.schemas s ON s.schema_id = o.schema_id
    LEFT  JOIN sys.columns c ON c.object_id = perm.major_id
                            AND c.column_id = perm.minor_id
                            AND perm.minor_id > 0
    WHERE perm.class = 1
      AND s.name NOT IN ('sys','INFORMATION_SCHEMA')
),
sch_perm_n AS (
    /* Permisos a nivel esquema */
    SELECT
        perm.grantee_principal_id,
        perm.state,
        perm.permission_name COLLATE DATABASE_DEFAULT AS permission_name,
        (N'SCHEMA::' + s.name) COLLATE DATABASE_DEFAULT AS objeto,
        CAST(N'ESQUEMA' AS NVARCHAR(60)) COLLATE DATABASE_DEFAULT AS tipoObjeto
    FROM sys.database_permissions perm
    INNER JOIN sys.schemas s ON s.schema_id = perm.major_id
    WHERE perm.class = 3
      AND s.name NOT IN ('sys','INFORMATION_SCHEMA')
)

/* ============================================================
   RAMA 1: permisos a NIVEL BD (roles + permisos class 0)
   ============================================================ */
SELECT
  CASE WHEN sp.is_disabled = 1 THEN 'Inactivo' ELSE 'Activo' END AS estado,
  CASE dp.type
    WHEN 'S' THEN 'SQL Login'
    WHEN 'U' THEN 'Windows User'
    WHEN 'G' THEN 'Windows Group'
    WHEN 'A' THEN 'Rol de Aplicacion'
    ELSE dp.type_desc
  END AS tipoUsuario,
  COALESCE(sp.name, dp.name) AS usuario,
  @inst                       AS instancia,
  ISNULL(@ip, 'N/A')          AS ip,
  DB_NAME()                   AS baseDatos,
  ISNULL(drole.name, 'Sin rol de BD') AS rolBD,
  CAST(N'' AS NVARCHAR(400))  AS objeto,
  CAST(N'BD' AS NVARCHAR(60)) AS tipoObjeto,
  CASE
    WHEN perm.permission_name IS NOT NULL THEN perm.permission_name
    ELSE 'MEMBER (rol heredado)'
  END AS tipoPermiso,
  CASE perm.state
    WHEN 'G' THEN 'GRANTED'
    WHEN 'D' THEN 'DENIED'
    WHEN 'R' THEN 'REVOKED'
    WHEN 'W' THEN 'GRANTED WITH GRANT'
    ELSE 'GRANTED'
  END AS estadoPermiso,
  CASE
    WHEN drole.name IN ('db_owner','sysadmin','securityadmin','db_securityadmin')
      OR perm.permission_name IN ('CONTROL','TAKE OWNERSHIP','ALTER ANY USER','ALTER ANY ROLE')
      THEN 'Alto'
    WHEN drole.name IN ('db_ddladmin','db_accessadmin','db_datawriter','db_backupoperator')
      OR perm.permission_name IN ('ALTER','INSERT','UPDATE','DELETE','EXECUTE','REFERENCES')
      THEN 'Medio'
    ELSE 'Bajo'
  END AS riesgo,
  CONVERT(NVARCHAR(19), ISNULL(s.last_login, sp.modify_date), 120) AS ultimaConexion,
  ISNULL(dp.default_schema_name, 'dbo')        AS perfil,
  CONVERT(NVARCHAR(19), dp.create_date, 120)   AS fechaCreacion
FROM dp_n dp
LEFT JOIN sp_n sp                          ON dp.sid = sp.sid
LEFT JOIN sys.database_role_members drm    ON dp.principal_id = drm.member_principal_id
LEFT JOIN dp_n drole                       ON drm.role_principal_id = drole.principal_id
LEFT JOIN perm_n perm                      ON perm.grantee_principal_id = dp.principal_id
                                           OR perm.grantee_principal_id = drole.principal_id
LEFT JOIN @sessions s                      ON s.login_name = COALESCE(sp.name, dp.name)
WHERE dp.type NOT IN ('R')
  AND dp.name NOT IN ('dbo','guest','INFORMATION_SCHEMA','sys',
                      '##MS_PolicyEventProcessingLogin##','##MS_PolicyTsqlExecutionLogin##')
  AND dp.is_fixed_role = 0
  AND (drole.name IS NOT NULL OR perm.permission_name IS NOT NULL)
  /* Nota: antes se ocultaban los usuarios sin login de servidor (huérfanos).
     Ahora SÍ se muestran para la auditoría. */

UNION ALL

/* ============================================================
   RAMA 2: permisos a NIVEL OBJETO y COLUMNA (class 1)
   ============================================================ */
SELECT
  CASE WHEN sp.is_disabled = 1 THEN 'Inactivo' ELSE 'Activo' END AS estado,
  CASE dp.type
    WHEN 'S' THEN 'SQL Login'
    WHEN 'U' THEN 'Windows User'
    WHEN 'G' THEN 'Windows Group'
    WHEN 'A' THEN 'Rol de Aplicacion'
    ELSE dp.type_desc
  END AS tipoUsuario,
  COALESCE(sp.name, dp.name) AS usuario,
  @inst                       AS instancia,
  ISNULL(@ip, 'N/A')          AS ip,
  DB_NAME()                   AS baseDatos,
  'Permiso directo'           AS rolBD,
  op.objeto                   AS objeto,
  op.tipoObjeto               AS tipoObjeto,
  op.permission_name          AS tipoPermiso,
  CASE op.state
    WHEN 'G' THEN 'GRANTED'
    WHEN 'D' THEN 'DENIED'
    WHEN 'R' THEN 'REVOKED'
    WHEN 'W' THEN 'GRANTED WITH GRANT'
    ELSE 'GRANTED'
  END AS estadoPermiso,
  CASE
    WHEN op.permission_name IN ('CONTROL','TAKE OWNERSHIP','ALTER','ALTER ANY')
      THEN 'Alto'
    WHEN op.permission_name IN ('INSERT','UPDATE','DELETE','EXECUTE','REFERENCES')
      THEN 'Medio'
    ELSE 'Bajo'
  END AS riesgo,
  CONVERT(NVARCHAR(19), ISNULL(s.last_login, sp.modify_date), 120) AS ultimaConexion,
  ISNULL(dp.default_schema_name, 'dbo')        AS perfil,
  CONVERT(NVARCHAR(19), dp.create_date, 120)   AS fechaCreacion
FROM dp_n dp
LEFT  JOIN sp_n sp        ON dp.sid = sp.sid
INNER JOIN obj_perm_n op  ON op.grantee_principal_id = dp.principal_id
LEFT  JOIN @sessions s    ON s.login_name = COALESCE(sp.name, dp.name)
WHERE dp.type NOT IN ('R')
  AND dp.name NOT IN ('dbo','guest','INFORMATION_SCHEMA','sys',
                      '##MS_PolicyEventProcessingLogin##','##MS_PolicyTsqlExecutionLogin##')
  AND dp.is_fixed_role = 0

UNION ALL

/* ============================================================
   RAMA 2b: permisos a NIVEL OBJETO heredados via ROL
   ============================================================ */
SELECT
  CASE WHEN sp.is_disabled = 1 THEN 'Inactivo' ELSE 'Activo' END AS estado,
  CASE dp.type
    WHEN 'S' THEN 'SQL Login'
    WHEN 'U' THEN 'Windows User'
    WHEN 'G' THEN 'Windows Group'
    WHEN 'A' THEN 'Rol de Aplicacion'
    ELSE dp.type_desc
  END AS tipoUsuario,
  COALESCE(sp.name, dp.name) AS usuario,
  @inst                       AS instancia,
  ISNULL(@ip, 'N/A')          AS ip,
  DB_NAME()                   AS baseDatos,
  drole.name                  AS rolBD,
  op.objeto                   AS objeto,
  op.tipoObjeto               AS tipoObjeto,
  op.permission_name          AS tipoPermiso,
  CASE op.state
    WHEN 'G' THEN 'GRANTED'
    WHEN 'D' THEN 'DENIED'
    WHEN 'R' THEN 'REVOKED'
    WHEN 'W' THEN 'GRANTED WITH GRANT'
    ELSE 'GRANTED'
  END AS estadoPermiso,
  CASE
    WHEN op.permission_name IN ('CONTROL','TAKE OWNERSHIP','ALTER','ALTER ANY')
      THEN 'Alto'
    WHEN op.permission_name IN ('INSERT','UPDATE','DELETE','EXECUTE','REFERENCES')
      THEN 'Medio'
    ELSE 'Bajo'
  END AS riesgo,
  CONVERT(NVARCHAR(19), ISNULL(s.last_login, sp.modify_date), 120) AS ultimaConexion,
  ISNULL(dp.default_schema_name, 'dbo')        AS perfil,
  CONVERT(NVARCHAR(19), dp.create_date, 120)   AS fechaCreacion
FROM dp_n dp
LEFT  JOIN sp_n sp                       ON dp.sid = sp.sid
INNER JOIN sys.database_role_members drm ON dp.principal_id = drm.member_principal_id
INNER JOIN dp_n drole                    ON drm.role_principal_id = drole.principal_id
INNER JOIN obj_perm_n op                 ON op.grantee_principal_id = drole.principal_id
LEFT  JOIN @sessions s                   ON s.login_name = COALESCE(sp.name, dp.name)
WHERE dp.type NOT IN ('R')
  AND dp.name NOT IN ('dbo','guest','INFORMATION_SCHEMA','sys',
                      '##MS_PolicyEventProcessingLogin##','##MS_PolicyTsqlExecutionLogin##')
  AND dp.is_fixed_role = 0

UNION ALL

/* ============================================================
   RAMA 3: permisos a NIVEL ESQUEMA (class 3)
   ============================================================ */
SELECT
  CASE WHEN sp.is_disabled = 1 THEN 'Inactivo' ELSE 'Activo' END AS estado,
  CASE dp.type
    WHEN 'S' THEN 'SQL Login'
    WHEN 'U' THEN 'Windows User'
    WHEN 'G' THEN 'Windows Group'
    WHEN 'A' THEN 'Rol de Aplicacion'
    ELSE dp.type_desc
  END AS tipoUsuario,
  COALESCE(sp.name, dp.name) AS usuario,
  @inst                       AS instancia,
  ISNULL(@ip, 'N/A')          AS ip,
  DB_NAME()                   AS baseDatos,
  'Permiso directo'           AS rolBD,
  scp.objeto                  AS objeto,
  scp.tipoObjeto              AS tipoObjeto,
  scp.permission_name         AS tipoPermiso,
  CASE scp.state
    WHEN 'G' THEN 'GRANTED'
    WHEN 'D' THEN 'DENIED'
    WHEN 'R' THEN 'REVOKED'
    WHEN 'W' THEN 'GRANTED WITH GRANT'
    ELSE 'GRANTED'
  END AS estadoPermiso,
  CASE
    WHEN scp.permission_name IN ('CONTROL','TAKE OWNERSHIP','ALTER')
      THEN 'Alto'
    WHEN scp.permission_name IN ('INSERT','UPDATE','DELETE','EXECUTE','REFERENCES')
      THEN 'Medio'
    ELSE 'Bajo'
  END AS riesgo,
  CONVERT(NVARCHAR(19), ISNULL(s.last_login, sp.modify_date), 120) AS ultimaConexion,
  ISNULL(dp.default_schema_name, 'dbo')        AS perfil,
  CONVERT(NVARCHAR(19), dp.create_date, 120)   AS fechaCreacion
FROM dp_n dp
LEFT  JOIN sp_n sp        ON dp.sid = sp.sid
INNER JOIN sch_perm_n scp ON scp.grantee_principal_id = dp.principal_id
LEFT  JOIN @sessions s    ON s.login_name = COALESCE(sp.name, dp.name)
WHERE dp.type NOT IN ('R')
  AND dp.name NOT IN ('dbo','guest','INFORMATION_SCHEMA','sys',
                      '##MS_PolicyEventProcessingLogin##','##MS_PolicyTsqlExecutionLogin##')
  AND dp.is_fixed_role = 0

UNION ALL

/* ============================================================
   RAMA 3b: permisos a NIVEL ESQUEMA heredados via ROL
   ============================================================ */
SELECT
  CASE WHEN sp.is_disabled = 1 THEN 'Inactivo' ELSE 'Activo' END AS estado,
  CASE dp.type
    WHEN 'S' THEN 'SQL Login'
    WHEN 'U' THEN 'Windows User'
    WHEN 'G' THEN 'Windows Group'
    WHEN 'A' THEN 'Rol de Aplicacion'
    ELSE dp.type_desc
  END AS tipoUsuario,
  COALESCE(sp.name, dp.name) AS usuario,
  @inst                       AS instancia,
  ISNULL(@ip, 'N/A')          AS ip,
  DB_NAME()                   AS baseDatos,
  drole.name                  AS rolBD,
  scp.objeto                  AS objeto,
  scp.tipoObjeto              AS tipoObjeto,
  scp.permission_name         AS tipoPermiso,
  CASE scp.state
    WHEN 'G' THEN 'GRANTED'
    WHEN 'D' THEN 'DENIED'
    WHEN 'R' THEN 'REVOKED'
    WHEN 'W' THEN 'GRANTED WITH GRANT'
    ELSE 'GRANTED'
  END AS estadoPermiso,
  CASE
    WHEN scp.permission_name IN ('CONTROL','TAKE OWNERSHIP','ALTER')
      THEN 'Alto'
    WHEN scp.permission_name IN ('INSERT','UPDATE','DELETE','EXECUTE','REFERENCES')
      THEN 'Medio'
    ELSE 'Bajo'
  END AS riesgo,
  CONVERT(NVARCHAR(19), ISNULL(s.last_login, sp.modify_date), 120) AS ultimaConexion,
  ISNULL(dp.default_schema_name, 'dbo')        AS perfil,
  CONVERT(NVARCHAR(19), dp.create_date, 120)   AS fechaCreacion
FROM dp_n dp
LEFT  JOIN sp_n sp                       ON dp.sid = sp.sid
INNER JOIN sys.database_role_members drm ON dp.principal_id = drm.member_principal_id
INNER JOIN dp_n drole                    ON drm.role_principal_id = drole.principal_id
INNER JOIN sch_perm_n scp                ON scp.grantee_principal_id = drole.principal_id
LEFT  JOIN @sessions s                   ON s.login_name = COALESCE(sp.name, dp.name)
WHERE dp.type NOT IN ('R')
  AND dp.name NOT IN ('dbo','guest','INFORMATION_SCHEMA','sys',
                      '##MS_PolicyEventProcessingLogin##','##MS_PolicyTsqlExecutionLogin##')
  AND dp.is_fixed_role = 0

OPTION (RECOMPILE);
`;

/* ── Query: logins y permisos a NIVEL DE SERVIDOR ────────────────────────── */
/*  Se ejecuta UNA SOLA VEZ por instancia (antes se duplicaba x cada BD).    */
const PERMISOS_SRV_SQL = `
USE [master];
SET NOCOUNT ON;

DECLARE @inst NVARCHAR(256) = @@SERVERNAME;
DECLARE @ip   NVARCHAR(50)  = (
  SELECT TOP 1 local_net_address FROM sys.dm_exec_connections
  WHERE local_net_address IS NOT NULL
);

DECLARE @sessions TABLE (
  login_name NVARCHAR(256) COLLATE DATABASE_DEFAULT PRIMARY KEY,
  last_login DATETIME
);
INSERT INTO @sessions(login_name, last_login)
SELECT login_name COLLATE DATABASE_DEFAULT, MAX(login_time)
FROM sys.dm_exec_sessions
WHERE login_name IS NOT NULL AND login_name <> ''
GROUP BY login_name;

/* ---- CTEs de normalizacion de collation (ver comentario en DB_SQL) ---- */
;WITH sp_n AS (
    SELECT
        principal_id, is_disabled, modify_date, create_date, type,
        name                  COLLATE DATABASE_DEFAULT AS name,
        type_desc             COLLATE DATABASE_DEFAULT AS type_desc,
        default_database_name COLLATE DATABASE_DEFAULT AS default_database_name
    FROM sys.server_principals
    WHERE type IN ('S','U','G')
),
srv_role_n AS (
    SELECT
        principal_id,
        name COLLATE DATABASE_DEFAULT AS name
    FROM sys.server_principals
    WHERE type = 'R'
),
srv_perm_n AS (
    SELECT
        grantee_principal_id, class, state,
        permission_name COLLATE DATABASE_DEFAULT AS permission_name
    FROM sys.server_permissions
    WHERE class = 100
)
SELECT
  CASE WHEN sp.is_disabled = 1 THEN 'Inactivo' ELSE 'Activo' END AS estado,
  CASE sp.type
    WHEN 'S' THEN 'SQL Login'
    WHEN 'U' THEN 'Windows User'
    WHEN 'G' THEN 'Windows Group'
    ELSE sp.type_desc
  END                                                       AS tipoUsuario,
  sp.name                                                   AS usuario,
  @inst                                                     AS instancia,
  ISNULL(@ip, 'N/A')                                        AS ip,
  'master (nivel servidor)'                                 AS baseDatos,
  ISNULL(srv_role.name, 'Sin rol servidor')                 AS rolBD,
  CAST(N'' AS NVARCHAR(400))                                AS objeto,
  CAST(N'SERVIDOR' AS NVARCHAR(60))                         AS tipoObjeto,
  ISNULL(srv_perm.permission_name, 'MEMBER (rol heredado)') AS tipoPermiso,
  CASE srv_perm.state
    WHEN 'G' THEN 'GRANTED' WHEN 'D' THEN 'DENIED'
    WHEN 'R' THEN 'REVOKED' WHEN 'W' THEN 'GRANTED WITH GRANT'
    ELSE 'GRANTED'
  END                                                       AS estadoPermiso,
  CASE
    WHEN srv_role.name IN ('sysadmin','securityadmin','serveradmin','setupadmin')
      OR srv_perm.permission_name IN ('CONTROL SERVER','ALTER ANY LOGIN','ALTER ANY DATABASE')
      THEN 'Alto'
    WHEN srv_role.name IN ('processadmin','diskadmin','dbcreator','bulkadmin')
      OR srv_perm.permission_name IN ('CREATE ANY DATABASE','ALTER SERVER STATE')
      THEN 'Medio'
    ELSE 'Bajo'
  END                                                       AS riesgo,
  CONVERT(NVARCHAR(19), ISNULL(s.last_login, sp.modify_date), 120) AS ultimaConexion,
  ISNULL(sp.default_database_name, 'master')                AS perfil,
  CONVERT(NVARCHAR(19), sp.create_date, 120)                AS fechaCreacion
FROM sp_n sp
LEFT JOIN sys.server_role_members srm ON sp.principal_id = srm.member_principal_id
LEFT JOIN srv_role_n srv_role         ON srm.role_principal_id = srv_role.principal_id
LEFT JOIN srv_perm_n srv_perm         ON srv_perm.grantee_principal_id = sp.principal_id
LEFT JOIN @sessions s                 ON s.login_name = sp.name
WHERE sp.name NOT LIKE '##%'
  AND sp.name NOT IN ('sa','NT AUTHORITY\\SYSTEM','NT SERVICE\\SQLSERVERAGENT')
  AND (srv_role.name IS NOT NULL OR srv_perm.permission_name IS NOT NULL)
OPTION (RECOMPILE);
`;

/* ── Query: Objetos + sus dependencias (arbol) ───────────────────────────── */
const OBJETOS_SQL = `
SET NOCOUNT ON;

SELECT
    o.object_id AS parentId,
    SCHEMA_NAME(o.schema_id) COLLATE DATABASE_DEFAULT AS parentSchema,
    o.name                   COLLATE DATABASE_DEFAULT AS parentName,
    o.type_desc              COLLATE DATABASE_DEFAULT AS parentType,
    ISNULL(sed.referenced_schema_name,
           ISNULL(SCHEMA_NAME(child.schema_id), 'dbo')) COLLATE DATABASE_DEFAULT AS childSchema,
    sed.referenced_entity_name COLLATE DATABASE_DEFAULT AS childName,
    ISNULL(child.type_desc, 'EXTERNO') COLLATE DATABASE_DEFAULT AS childType
FROM sys.objects o
LEFT JOIN sys.sql_expression_dependencies sed ON sed.referencing_id = o.object_id
LEFT JOIN sys.objects child                   ON child.object_id    = sed.referenced_id
WHERE o.type IN ('V','P','FN','IF','TF','U','TR','P0','X','PC')
  AND SCHEMA_NAME(o.schema_id) NOT IN ('sys','INFORMATION_SCHEMA')
  AND o.is_ms_shipped = 0
ORDER BY parentSchema, o.type_desc, o.name, childSchema, childName;
`;

/* ── Config de conexion por instancia ─────────────────────────────────────── */
function buildConfig(inst) {
  const poolOpts = { max: 10, min: 1, idleTimeoutMillis: 60000 };

  if (inst.windowsAuth) {
    const srv = inst.instance
      ? `${inst.server}\\${inst.instance}`
      : `${inst.server},${inst.port || 1433}`;
    return {
      connectionString:
        `Server=${srv};Database=master;Trusted_Connection=Yes;` +
        `Driver={ODBC Driver 17 for SQL Server};`,
      driver: 'msnodesqlv8',
      options: {
        trustServerCertificate: true,
        connectTimeout: CONNECT_TIMEOUT_MS,
        requestTimeout: QUERY_TIMEOUT_MS,
      },
      pool: poolOpts,
    };
  }
  return {
    user: inst.user,
    password: inst.password,
    server: inst.server,
    port: Number(inst.port) || 1433,
    options: {
      instanceName: inst.instance || undefined,
      encrypt: inst.encrypt ?? false,
      trustServerCertificate: true,
      connectTimeout: CONNECT_TIMEOUT_MS,
      requestTimeout: QUERY_TIMEOUT_MS,
    },
    pool: poolOpts,
  };
}

/* ── Pool Manager (pools persistentes por instancia) ──────────────────────── */
const poolCache = new Map(); // name -> { pool, connectedAt, lastError }

async function getPool(inst) {
  const cached = poolCache.get(inst.name);
  if (cached?.pool?.connected) return cached.pool;
  if (cached?.pool) {
    try { await cached.pool.close(); } catch (_) {}
  }
  log('info', `abriendo pool -> ${inst.name} (${inst.server})`);
  try {
    const pool = await new sql.ConnectionPool(buildConfig(inst)).connect();
    pool.on('error', err => log('error', `pool ${inst.name}:`, err.message));
    poolCache.set(inst.name, { pool, connectedAt: new Date(), lastError: null });
    return pool;
  } catch (e) {
    poolCache.set(inst.name, { pool: null, connectedAt: null, lastError: e.message });
    throw e;
  }
}

/* Pool DEDICADO para la carga de módulos (dependencias), con requestTimeout alto.
   El driver msnodesqlv8 NO respeta el timeout por consulta, solo el del pool, así
   que las operativas siguen a 30s y SOLO los módulos tienen margen (120s).        */
const MOD_REQUEST_TIMEOUT_MS = 120000;
const modPoolCache = new Map();   // name -> pool
async function getModPool(inst) {
  const cached = modPoolCache.get(inst.name);
  if (cached?.connected) return cached;
  if (cached) { try { await cached.close(); } catch (_) {} }
  const cfg = buildConfig(inst);
  cfg.options = { ...(cfg.options || {}), requestTimeout: MOD_REQUEST_TIMEOUT_MS };
  const pool = await new sql.ConnectionPool(cfg).connect();
  pool.on('error', err => log('error', `modpool ${inst.name}:`, err.message));
  modPoolCache.set(inst.name, pool);
  return pool;
}

async function closeAllPools() {
  for (const [name, pool] of modPoolCache) {
    try { if (pool) await pool.close(); } catch (e) { log('warn', `cerrando modpool ${name}:`, e.message); }
  }
  modPoolCache.clear();
  for (const [name, entry] of poolCache) {
    try {
      if (entry.pool) await entry.pool.close();
      log('info', `pool ${name} cerrado`);
    } catch (e) {
      log('warn', `cerrando pool ${name}:`, e.message);
    }
  }
  poolCache.clear();
}

/* ── Cache de resultados en memoria con TTL ──────────────────────────────── */
const resultCache = new Map(); // key -> { data, ts }
const cacheStats  = { hits: 0, misses: 0, sets: 0 };

function cacheGet(key) {
  const e = resultCache.get(key);
  if (!e) { cacheStats.misses++; return null; }
  const ttl = e.ttlMs || CACHE_TTL_MS;
  if (Date.now() - e.ts > ttl) {
    resultCache.delete(key);
    cacheStats.misses++;
    return null;
  }
  cacheStats.hits++;
  return e;
}
function cacheSet(key, data) {
  cacheStats.sets++;
  resultCache.set(key, { data, ts: Date.now() });
}
function cacheSetTtl(key, data, ttlSec) {
  cacheStats.sets++;
  resultCache.set(key, { data, ts: Date.now(), ttlMs: ttlSec * 1000 });
}
function cacheClear() {
  const n = resultCache.size;
  resultCache.clear();
  return n;
}

/* ── Limitador de concurrencia (sin dependencias) ────────────────────────── */
async function pMap(items, mapper, concurrency) {
  const results = new Array(items.length);
  let idx = 0;
  async function worker() {
    while (true) {
      const i = idx++;
      if (i >= items.length) return;
      try {
        results[i] = { status: 'fulfilled', value: await mapper(items[i], i) };
      } catch (e) {
        results[i] = { status: 'rejected', reason: e, item: items[i] };
      }
    }
  }
  const n = Math.min(concurrency, items.length);
  await Promise.all(Array.from({ length: n }, worker));
  return results;
}

/* ── Consultar una BD individual con timeout por query ───────────────────── */
async function queryOneDb(pool, dbName) {
  const req = pool.request();
  req.timeout = QUERY_TIMEOUT_MS;
  // El batch incluye el USE; @sessions y variables se recalculan en el batch.
  const res = await req.query(`USE [${dbName}];\n${PERMISOS_DB_SQL}`);
  return res.recordset;
}

/* ── Consultar una instancia completa ────────────────────────────────────── */
async function queryInstance(inst) {
  const t0 = Date.now();
  const pool = await getPool(inst);

  /* 1) lista de BDs de usuario */
  const dbRes = await pool.request().query(
    `SELECT name FROM sys.databases
     WHERE state_desc='ONLINE'
       AND name NOT IN ('master','tempdb','model','msdb')
     ORDER BY name;`
  );
  const allDbs = dbRes.recordset.map(r => r.name);

  /* 1b) aplicar excludeDbs (por instancia, case-insensitive) */
  const excludeSet = new Set((inst.excludeDbs || []).map(d => String(d).toLowerCase()));
  const userDbs   = allDbs.filter(n => !excludeSet.has(n.toLowerCase()));
  const skipped   = allDbs.filter(n =>  excludeSet.has(n.toLowerCase()));
  if (skipped.length) {
    log('info', `${inst.name}: omitiendo ${skipped.length} BD(s) por excludeDbs -> [${skipped.join(', ')}]`);
  }

  /* 2) query a NIVEL SERVIDOR (una sola vez) */
  const serverRows = [];
  const dbErrors   = [];
  try {
    const r = await pool.request().query(PERMISOS_SRV_SQL);
    serverRows.push(...r.recordset);
  } catch (e) {
    dbErrors.push({ db: '<servidor>', error: e.message });
    log('warn', `${inst.name} <servidor>: ${e.message}`);
  }

  /* 3) query por cada BD en paralelo con limite */
  const dbResults = await pMap(userDbs, async (db) => {
    try {
      return await queryOneDb(pool, db);
    } catch (e) {
      dbErrors.push({ db, error: e.message });
      log('warn', `${inst.name}[${db}]: ${e.message}`);
      return [];
    }
  }, DB_CONCURRENCY);

  const rows = [...serverRows];
  for (const r of dbResults) if (r.status === 'fulfilled') rows.push(...r.value);

  /* Sobrescribir 'instancia' con el nombre amigable del .env para que sea
     consistente en toda la app (evita que @@SERVERNAME rompa las lookups
     de endpoints como /objetos/deps).                                     */
  for (const row of rows) row.instancia = inst.name;

  const elapsedMs = Date.now() - t0;
  log('info', `${inst.name}: ${rows.length} filas, ${userDbs.length} BDs, ${elapsedMs} ms`);
  return { instance: inst.name, rows, dbErrors, elapsedMs };
}

/* ── App ──────────────────────────────────────────────────────────────────── */
const app = express();
app.disable('x-powered-by');                 // no revelar el framework

/* CORS: la app se sirve en el MISMO origen que su API, así que por defecto NO se
   habilita CORS de terceros. Si necesitas consumir la API desde otro origen,
   define CORS_ORIGIN en .env (ej. CORS_ORIGIN=http://192.168.0.191:3000).      */
const CORS_ORIGIN = process.env.CORS_ORIGIN || '';
app.use(cors({ origin: CORS_ORIGIN ? CORS_ORIGIN.split(',').map(s => s.trim()) : false }));

/* Cabeceras de seguridad básicas (sin CSP estricta para no romper el HTML inline).
   X-Frame-Options en SAMEORIGIN porque la app embebe el visor del roadmap en un
   iframe del mismo origen.                                                      */
app.use((_req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'SAMEORIGIN');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('X-XSS-Protection', '0');     // se desactiva el filtro legacy (buggy); se confía en el escape propio
  next();
});

app.use(express.json({ limit: '1mb' }));     // límite de cuerpo para evitar abuso de memoria

/* ── AUTENTICACIÓN ────────────────────────────────────────────────────────
   Login simple basado en credenciales del .env (sin dependencias externas,
   apto para entorno air-gapped). Genera un token opaco guardado en memoria
   con expiración. El frontend lo envía en el header Authorization.

   Config en .env:
     AUTH_ENABLED=true
     AUTH_USERS=admin:claveSegura,consulta:otraClave
     AUTH_TTL_HOURS=12
   Si AUTH_ENABLED != true, la app queda abierta (comportamiento anterior).  */
const AUTH_ENABLED  = (process.env.AUTH_ENABLED || 'false').toLowerCase() === 'true';
const AUTH_TTL_MS   = (parseInt(process.env.AUTH_TTL_HOURS || '12', 10)) * 3600 * 1000;
const AUTH_USERS    = new Map();
(process.env.AUTH_USERS || '').split(',').forEach(pair => {
  const idx = pair.indexOf(':');
  if (idx > 0) AUTH_USERS.set(pair.slice(0, idx).trim(), pair.slice(idx + 1).trim());
});
const authTokens = new Map();   // token -> { user, exp }
const crypto = require('crypto');

/* Aviso de arranque: dejar explícito el estado de la seguridad en el log */
if (!AUTH_ENABLED) {
  log('warn', '############################################################');
  log('warn', '#  AUTH_ENABLED != true  ->  APP ABIERTA, SIN LOGIN        #');
  log('warn', '#  Cualquiera con acceso de red entra. Pon AUTH_ENABLED=true#');
  log('warn', '############################################################');
} else if (AUTH_USERS.size === 0) {
  log('warn', 'AUTH_ENABLED=true pero AUTH_USERS vacío: NADIE podrá iniciar sesión. Configura AUTH_USERS en .env');
} else {
  log('info', `Auth activa. Usuarios: ${[...AUTH_USERS.keys()].join(', ')}`);
}

function makeToken() {
  return crypto.randomBytes(32).toString('hex');   // 256 bits de entropía
}
/* Barrido periódico: elimina tokens vencidos y bloqueos de login expirados para
   que los mapas en memoria no crezcan sin límite.                               */
setInterval(() => {
  const now = Date.now();
  for (const [t, e] of authTokens) if (now > e.exp) authTokens.delete(t);
  for (const [ip, e] of loginFails) if ((!e.until || now > e.until) && !e.count) loginFails.delete(ip);
}, 10 * 60 * 1000).unref();
function checkToken(tok) {
  const e = authTokens.get(tok);
  if (!e) return null;
  if (Date.now() > e.exp) { authTokens.delete(tok); return null; }
  return e;
}
/* Comparación en tiempo constante. Sólo da true si AMBOS son strings
   idénticos byte a byte. Un valor que no sea string (true, 2, un objeto o
   arreglo que mande el cliente en el JSON) NUNCA coincide: así "true" u otro
   valor "truthy" jamás pasa como contraseña. */
function samePassword(expected, actual) {
  if (typeof expected !== 'string' || typeof actual !== 'string') return false;
  const a = Buffer.from(expected, 'utf8');
  const b = Buffer.from(actual,   'utf8');
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

/* Anti fuerza bruta: bloqueo temporal por IP tras varios fallos seguidos */
const LOGIN_MAX_FAILS = 5;
const LOGIN_LOCK_MS   = 60 * 1000;       // 60 segundos
const loginFails = new Map();            // ip -> { count, until }
function loginBlockedSec(ip) {
  const e = loginFails.get(ip);
  if (e && e.until && Date.now() < e.until) return Math.ceil((e.until - Date.now()) / 1000);
  return 0;
}
function noteLoginFail(ip) {
  const e = loginFails.get(ip) || { count: 0, until: 0 };
  e.count++;
  if (e.count >= LOGIN_MAX_FAILS) { e.until = Date.now() + LOGIN_LOCK_MS; e.count = 0; }
  loginFails.set(ip, e);
}

/* POST /auth/login { user, pass } -> { token, user, expEpoch } */
app.post('/auth/login', (req, res) => {
  if (!AUTH_ENABLED) return res.json({ token: 'disabled', user: 'anon', authDisabled: true });
  /* IP real del socket (NO X-Forwarded-For, que el cliente puede falsificar para
     evadir el bloqueo). Solo se confía en XFF si hay un proxy declarado.         */
  const TRUST_PROXY = (process.env.TRUST_PROXY || 'false').toLowerCase() === 'true';
  const ip = ((TRUST_PROXY && req.headers['x-forwarded-for']
                ? String(req.headers['x-forwarded-for']).split(',')[0]
                : req.socket?.remoteAddress) || 'desconocida').toString().trim();

  const espera = loginBlockedSec(ip);
  if (espera) {
    log('warn', `login BLOQUEADO ip=${ip} (${espera}s restantes)`);
    return res.status(429).json({ error: `Demasiados intentos fallidos. Espera ${espera} segundos e intenta de nuevo.` });
  }

  const { user, pass } = req.body || {};
  const u = (typeof user === 'string' ? user.trim() : '');
  const expected = AUTH_USERS.get(u);           // undefined si el usuario no existe
  if (!expected || !samePassword(expected, pass)) {
    noteLoginFail(ip);
    log('info', `login FALLIDO usuario='${u}' ip=${ip}`);
    return res.status(401).json({ error: 'Usuario o contraseña incorrectos.' });
  }

  loginFails.delete(ip);                         // éxito -> limpiar contador
  const token = makeToken();
  const exp = Date.now() + AUTH_TTL_MS;
  authTokens.set(token, { user: u, exp });
  log('info', `login OK usuario='${u}' ip=${ip}`);
  res.json({ token, user: u, expEpoch: exp });
});

/* GET /auth/status -> si auth está activo y si el token es válido */
app.get('/auth/status', (req, res) => {
  if (!AUTH_ENABLED) return res.json({ authEnabled: false });
  const tok = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
  const e = checkToken(tok);
  res.json({ authEnabled: true, valid: !!e, user: e ? e.user : null });
});

/* POST /auth/logout */
app.post('/auth/logout', (req, res) => {
  const tok = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
  authTokens.delete(tok);
  res.json({ ok: true });
});

/* Nunca servir código fuente, secretos ni scripts del servidor, con o sin auth.
   (express.static servía TODA la carpeta: .env lo ignora por defecto, pero
   server.js, roadmap_data.js, los .sql y package.json SÍ se exponían.)         */
const BLOCKED_FILES = /(^|\/)(server\.js|roadmap_data\.js|rm_block\.js|package(-lock)?\.json|resolver_alias\.json)$|\.(env|sql|md|log|ps1|bak|example)$/i;

/* Rutas públicas (no requieren token) */
const PUBLIC_PATHS = new Set(['/auth/login', '/auth/status', '/auth/logout', '/ping']);
/* Estáticos del frontend que pueden cargar sin token: necesarios para PINTAR el
   login. Los datos que piden por detrás (/roadmap, /permisos, …) sí exigen token. */
const STATIC_EXT = /\.(html|css|js|png|jpg|jpeg|gif|svg|ico|webp|woff2?|ttf|map)$/i;

app.use((req, res, next) => {
  if (BLOCKED_FILES.test(req.path)) return res.status(404).end();   // fuente/secretos: siempre 404
  if (!AUTH_ENABLED) return next();
  if (PUBLIC_PATHS.has(req.path)) return next();
  /* permitir SOLO la carcasa estática del front (raíz o archivos con extensión
     de activo); cualquier ruta de datos/API queda protegida por token.          */
  if (req.method === 'GET' && (req.path === '/' || STATIC_EXT.test(req.path))) return next();
  const tok = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
  if (!checkToken(tok)) return res.status(401).json({ error: 'No autenticado. Inicia sesión.' });
  next();
});

app.use(express.static(path.join(__dirname), { dotfiles: 'deny', index: ['index.html'] }));

/* Recolector EN VIVO del roadmap (JSON para el visor roadmap_viewer.html) */
const { registerRoadmapData } = require('./roadmap_data');
registerRoadmapData(app, { INSTANCES, getPool, getModPool, sql, QUERY_TIMEOUT_MS, log, fs, path, __dir: __dirname });

/* request logger ligero */
app.use((req, _res, next) => {
  log('debug', `${req.method} ${req.url}`);
  next();
});

/* ── Rutas ───────────────────────────────────────────────────────────────── */
app.get('/ping', (_req, res) => res.json({ pong: true, ts: new Date() }));

app.get('/health', (_req, res) => {
  res.json({
    status: 'ok',
    instances: INSTANCES.length,
    pools: Array.from(poolCache.entries()).map(([name, e]) => ({
      name,
      connected: !!e.pool?.connected,
      lastError: e.lastError,
      connectedAt: e.connectedAt,
    })),
    cache: { entries: resultCache.size, ttlSec: CACHE_TTL_MS / 1000, ...cacheStats },
    timestamp: new Date(),
  });
});

app.get('/instances', (_req, res) => {
  res.json(INSTANCES.map(i => ({ name: i.name, server: i.server })));
});

app.get('/metrics', (_req, res) => {
  res.json({
    uptimeSec: Math.round(process.uptime()),
    memoryMB:  Math.round(process.memoryUsage().rss / 1024 / 1024),
    cache:     { entries: resultCache.size, ...cacheStats },
    pools:     Array.from(poolCache.entries()).map(([name, e]) => ({
      name, connected: !!e.pool?.connected, lastError: e.lastError,
    })),
    config: {
      cacheTtlSec: CACHE_TTL_MS / 1000,
      dbConcurrency: DB_CONCURRENCY,
      queryTimeoutMs: QUERY_TIMEOUT_MS,
      connectTimeoutMs: CONNECT_TIMEOUT_MS,
    },
  });
});

app.delete('/cache', (_req, res) => {
  const cleared = cacheClear();
  log('info', `cache invalidado (${cleared} entradas)`);
  res.json({ cleared });
});

/* ── /objetos/dbs?instance=X : lista de BDs de una instancia ────────────── */
app.get('/objetos/dbs', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada` });
  try {
    const pool = await getPool(inst);
    const excludeSet = new Set((inst.excludeDbs || []).map(d => String(d).toLowerCase()));
    const r = await pool.request().query(
      `SELECT name FROM sys.databases
       WHERE state_desc='ONLINE' AND name NOT IN ('master','tempdb','model','msdb')
       ORDER BY name;`
    );
    const dbs = r.recordset.map(x => x.name).filter(n => !excludeSet.has(n.toLowerCase()));
    res.json({ instance: inst.name, dbs });
  } catch (e) {
    log('error', `/objetos/dbs ${inst.name}: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── /objetos?instance=X&db=Y : arbol de objetos + dependencias ────────── */
app.get('/objetos', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const dbName   = (req.query.db || '').toString();
  if (!instName || !dbName) return res.status(400).json({ error: 'Faltan parametros instance y db' });
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada` });

  const cacheKey = `objetos::${instName}::${dbName}`;
  const nocache = req.query.nocache === '1' || req.query.nocache === 'true';
  if (!nocache) {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  try {
    const t0 = Date.now();
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = QUERY_TIMEOUT_MS;
    const r = await reqQ.query(`USE [${dbName}];\n${OBJETOS_SQL}`);

    /* Agrupar por objeto padre */
    const map = new Map(); // key parentId -> obj
    for (const row of r.recordset) {
      let node = map.get(row.parentId);
      if (!node) {
        node = {
          id: row.parentId,
          schema: row.parentSchema,
          name: row.parentName,
          fullName: `${row.parentSchema}.${row.parentName}`,
          type: mapType(row.parentType),
          rawType: row.parentType,
          children: [],
        };
        map.set(row.parentId, node);
      }
      if (row.childName) {
        node.children.push({
          schema: row.childSchema,
          name: row.childName,
          fullName: `${row.childSchema}.${row.childName}`,
          type: mapType(row.childType),
          rawType: row.childType,
        });
      }
    }
    const objetos = Array.from(map.values());
    const payload = {
      instance: inst.name, db: dbName, total: objetos.length,
      elapsedMs: Date.now() - t0, objetos,
    };
    cacheSet(cacheKey, payload);
    log('info', `/objetos ${inst.name}[${dbName}] -> ${objetos.length} objetos, ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });
  } catch (e) {
    log('error', `/objetos ${inst.name}[${dbName}]: ${e.message}`);
    let msg = e.message;
    if (/sql_expression_dependencies/i.test(e.message) && /denied/i.test(e.message)) {
      msg = 'Falta GRANT SELECT en sys.sql_expression_dependencies para audit_user. '
          + 'Corre fix_dependency_perms.sql como sysadmin en esta instancia.';
    }
    res.status(500).json({ error: msg });
  }
});

/* ── /objetos/deps?instance=X&db=Y&object=schema.name ────────────────────
   Devuelve dependencias de un objeto especifico en las dos direcciones:
     children: objetos que ESTE objeto usa (adelante)
     parents : objetos que usan a este (atras / impacto)
------------------------------------------------------------------------- */
app.get('/objetos/deps', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const dbName   = (req.query.db || '').toString();
  const objRaw   = (req.query.object || '').toString();
  if (!instName || !dbName || !objRaw)
    return res.status(400).json({ error: 'Faltan parametros instance, db, object' });
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada` });

  /* Normalizar el nombre:
     - "SCHEMA::x"        -> los esquemas no tienen deps individuales aqui
     - "dbo.Tabla.Columna" -> quedarse con "dbo.Tabla" para OBJECT_ID
     - "dbo.Tabla"        -> tal cual                                       */
  if (objRaw.startsWith('SCHEMA::'))
    return res.json({ instance:inst.name, db:dbName, object:objRaw,
                      note:'Los esquemas no tienen dependencias directas.',
                      children:[], parents:[] });

  let obj = objRaw;
  const parts = obj.split('.');
  if (parts.length >= 3) obj = parts[0] + '.' + parts[1];

  const cacheKey = `deps::${instName}::${dbName}::${obj}`;
  if (req.query.nocache !== '1') {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached:true, cachedAgeMs: Date.now() - hit.ts });
  }

  try {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = QUERY_TIMEOUT_MS;
    reqQ.input('objName', sql.NVarChar(400), obj);
    const r = await reqQ.query(`USE [${dbName}];
SET NOCOUNT ON;
DECLARE @oid int = OBJECT_ID(@objName);

/* ============================================================
   Descendientes (children): que USA este objeto (recursivo)
   ------------------------------------------------------------
   IMPORTANTE: dentro del UNION ALL recursivo SQL Server solo
   permite INNER JOIN. Por eso el JOIN con sys.objects para
   resolver nombre/tipo se hace DESPUES de la recursion.
   ============================================================ */
;WITH RecDeps AS (
    /* nivel 1: dependencias directas */
    SELECT
        1 AS lvl,
        sed.referenced_id AS objId,
        @oid AS parentId,
        sed.referenced_schema_name COLLATE DATABASE_DEFAULT AS ref_sch,
        sed.referenced_entity_name COLLATE DATABASE_DEFAULT AS ref_nm,
        CAST('/' + CAST(@oid AS NVARCHAR(10)) + '/' +
             ISNULL(CAST(sed.referenced_id AS NVARCHAR(10)),'x') + '/'
             AS NVARCHAR(MAX)) AS path
    FROM sys.sql_expression_dependencies sed
    WHERE sed.referencing_id = @oid

    UNION ALL

    /* niveles siguientes: solo INNER JOINs permitidos aqui */
    SELECT
        rd.lvl + 1,
        sed.referenced_id,
        rd.objId,
        sed.referenced_schema_name COLLATE DATABASE_DEFAULT,
        sed.referenced_entity_name COLLATE DATABASE_DEFAULT,
        CAST(rd.path + ISNULL(CAST(sed.referenced_id AS NVARCHAR(10)),'x') + '/'
             AS NVARCHAR(MAX))
    FROM RecDeps rd
    INNER JOIN sys.sql_expression_dependencies sed ON sed.referencing_id = rd.objId
    WHERE rd.objId IS NOT NULL
      AND CHARINDEX('/' + ISNULL(CAST(sed.referenced_id AS NVARCHAR(10)),'x') + '/', rd.path) = 0
),

/* ============================================================
   Ancestros (parents): quienes USAN este objeto (recursivo)
   Aca los parents siempre existen en sys.objects, INNER OK.
   ============================================================ */
RecParents AS (
    SELECT
        1 AS lvl,
        sed.referencing_id AS objId,
        @oid AS parentId,
        CAST('/' + CAST(@oid AS NVARCHAR(10)) + '/' +
             CAST(sed.referencing_id AS NVARCHAR(10)) + '/'
             AS NVARCHAR(MAX)) AS path
    FROM sys.sql_expression_dependencies sed
    WHERE sed.referenced_id = @oid

    UNION ALL

    SELECT
        rp.lvl + 1,
        sed.referencing_id,
        rp.objId,
        CAST(rp.path + CAST(sed.referencing_id AS NVARCHAR(10)) + '/'
             AS NVARCHAR(MAX))
    FROM RecParents rp
    INNER JOIN sys.sql_expression_dependencies sed ON sed.referenced_id = rp.objId
    WHERE CHARINDEX('/' + CAST(sed.referencing_id AS NVARCHAR(10)) + '/', rp.path) = 0
),

/* ------- Dedupe por (objId, parentId), quedandonos con lvl minimo ------- */
UniqDeps AS (
    SELECT objId, parentId, MIN(lvl) AS lvl,
           MAX(ref_sch) AS ref_sch, MAX(ref_nm) AS ref_nm
    FROM RecDeps
    GROUP BY objId, parentId
),
UniqParents AS (
    SELECT objId, parentId, MIN(lvl) AS lvl
    FROM RecParents
    GROUP BY objId, parentId
)

/* ------- Ahora si: LEFT JOIN con sys.objects para resolver nombres ----- */
SELECT
    'child' AS direction,
    ud.lvl,
    ud.objId,
    ud.parentId,
    COALESCE(SCHEMA_NAME(o.schema_id), ud.ref_sch, 'dbo') COLLATE DATABASE_DEFAULT AS sch,
    COALESCE(o.name, ud.ref_nm) COLLATE DATABASE_DEFAULT AS nm,
    ISNULL(o.type_desc, 'EXTERNO') COLLATE DATABASE_DEFAULT AS ty
FROM UniqDeps ud
LEFT JOIN sys.objects o ON o.object_id = ud.objId

UNION ALL

SELECT
    'parent' AS direction,
    up.lvl,
    up.objId,
    up.parentId,
    SCHEMA_NAME(o.schema_id) COLLATE DATABASE_DEFAULT AS sch,
    o.name                    COLLATE DATABASE_DEFAULT AS nm,
    o.type_desc               COLLATE DATABASE_DEFAULT AS ty
FROM UniqParents up
INNER JOIN sys.objects o ON o.object_id = up.objId

OPTION (MAXRECURSION 100);`);

    const children = [], parents = [];
    for (const row of r.recordset) {
      const item = {
        id: row.objId,
        /* nivel 1 = hijo directo del objeto raiz -> parentId = null
           para que el frontend lo identifique como nodo raiz del arbol. */
        parentId: row.lvl === 1 ? null : row.parentId,
        level: row.lvl,
        schema: row.sch, name: row.nm,
        fullName: `${row.sch}.${row.nm}`,
        type: mapType(row.ty), rawType: row.ty,
      };
      (row.direction === 'child' ? children : parents).push(item);
    }
    const payload = { instance: inst.name, db: dbName, object: obj,
                      rootId: null, children, parents };
    cacheSet(cacheKey, payload);
    res.json({ ...payload, cached: false });
  } catch (e) {
    log('error', `/objetos/deps ${inst.name}[${dbName}] ${obj}: ${e.message}`);
    /* Traducir errores comunes a mensajes accionables */
    let msg = e.message;
    if (/sql_expression_dependencies/i.test(e.message) && /denied/i.test(e.message)) {
      msg = 'Falta GRANT SELECT en sys.sql_expression_dependencies para audit_user. '
          + 'Corre fix_dependency_perms.sql como sysadmin en esta instancia.';
    }
    res.status(500).json({ error: msg });
  }
});

/* Traduccion de type_desc de SQL Server a etiquetas cortas para la UI */
function mapType(t) {
  const m = {
    USER_TABLE:'TABLA', VIEW:'VISTA',
    SQL_STORED_PROCEDURE:'PROCEDIMIENTO', CLR_STORED_PROCEDURE:'PROCEDIMIENTO',
    SQL_SCALAR_FUNCTION:'FUNCION', SQL_INLINE_TABLE_VALUED_FUNCTION:'FUNCION',
    SQL_TABLE_VALUED_FUNCTION:'FUNCION', CLR_SCALAR_FUNCTION:'FUNCION',
    CLR_TABLE_VALUED_FUNCTION:'FUNCION', AGGREGATE_FUNCTION:'FUNCION',
    SQL_TRIGGER:'TRIGGER', SYNONYM:'SINONIMO', EXTENDED_STORED_PROCEDURE:'PROCEDIMIENTO',
  };
  return m[t] || t;
}

/* ── SQL: Query Store ────────────────────────────────────────────────────
   Devuelve top 20 objetos (procs+funciones por object_id, vistas por
   match de texto) ordenados por # de ejecuciones en el rango. Si Query
   Store no esta habilitado en la BD, retorna una sola fila con
   estado='QS_DISABLED' para que el frontend muestre el aviso.            */
const EJEC_QS_SQL = `
SET NOCOUNT ON;

/* Verificar estado de Query Store */
DECLARE @qs_state nvarchar(60) = (
    SELECT TOP 1 actual_state_desc COLLATE DATABASE_DEFAULT
    FROM sys.database_query_store_options
);

IF @qs_state IS NULL OR @qs_state NOT IN (N'READ_WRITE', N'READ_ONLY')
BEGIN
    SELECT
        CAST(NULL AS nvarchar(400)) AS objeto,
        CAST(NULL AS nvarchar(60))  AS tipoObjeto,
        CAST(0    AS bigint)        AS ejecuciones,
        CAST(NULL AS datetime2)     AS ultima,
        ISNULL(@qs_state, N'DISABLED') COLLATE DATABASE_DEFAULT AS estado;
    RETURN;
END

DECLARE @cutoff datetime2 = DATEADD(day, -@days, GETUTCDATE());

;WITH proc_execs AS (
    /* Procs, funciones, triggers: object_id directo en query_store_query */
    SELECT
        s.name COLLATE DATABASE_DEFAULT + N'.' + o.name COLLATE DATABASE_DEFAULT AS objeto,
        o.type_desc COLLATE DATABASE_DEFAULT AS tipoObjeto,
        SUM(CAST(rs.count_executions AS bigint)) AS ejecuciones,
        MAX(rs.last_execution_time)              AS ultima
    FROM sys.query_store_query q
    JOIN sys.objects o                     ON o.object_id  = q.object_id
    JOIN sys.schemas s                     ON s.schema_id  = o.schema_id
    JOIN sys.query_store_plan p            ON p.query_id   = q.query_id
    JOIN sys.query_store_runtime_stats rs  ON rs.plan_id   = p.plan_id
    WHERE q.object_id IS NOT NULL
      AND rs.last_execution_time >= @cutoff
      AND o.type IN ('P','PC','FN','IF','TF','TR')
    GROUP BY o.object_id, s.name, o.name, o.type_desc
),
recent_texts AS (
    /* Textos ejecutados en el rango sin object_id (queries libres) */
    SELECT DISTINCT
        qt.query_text_id,
        LOWER(qt.query_sql_text) COLLATE DATABASE_DEFAULT AS txt_lower,
        rs.plan_id,
        rs.count_executions,
        rs.last_execution_time
    FROM sys.query_store_query_text qt
    JOIN sys.query_store_query       q  ON q.query_text_id = qt.query_text_id
    JOIN sys.query_store_plan        p  ON p.query_id     = q.query_id
    JOIN sys.query_store_runtime_stats rs ON rs.plan_id   = p.plan_id
    WHERE q.object_id IS NULL
      AND rs.last_execution_time >= @cutoff
),
view_execs AS (
    /* Vistas: match por texto usando CHARINDEX (mas rapido que LIKE'%%') */
    SELECT
        s.name COLLATE DATABASE_DEFAULT + N'.' + v.name COLLATE DATABASE_DEFAULT AS objeto,
        N'VIEW' COLLATE DATABASE_DEFAULT AS tipoObjeto,
        SUM(CAST(rt.count_executions AS bigint)) AS ejecuciones,
        MAX(rt.last_execution_time)              AS ultima
    FROM sys.views v
    JOIN sys.schemas s ON s.schema_id = v.schema_id
    JOIN recent_texts rt
      ON CHARINDEX(LOWER(s.name) + N'.' + LOWER(v.name), rt.txt_lower) > 0
      OR CHARINDEX(N'[' + LOWER(s.name) + N'].[' + LOWER(v.name) + N']', rt.txt_lower) > 0
    GROUP BY s.name, v.name
)
SELECT TOP 20
    objeto, tipoObjeto, ejecuciones, ultima,
    N'OK' COLLATE DATABASE_DEFAULT AS estado
FROM (
    SELECT * FROM proc_execs
    UNION ALL
    SELECT * FROM view_execs
) x
WHERE ejecuciones > 0
ORDER BY ejecuciones DESC;
`;

/* ── SQL: DMV (real-time desde cache del plan) ───────────────────────────
   Fuentes:
     - sys.dm_exec_procedure_stats: ejecuciones agregadas por proc/func
     - sys.dm_exec_query_stats + dm_exec_sql_text: queries cacheados,
       filtrados a los que estan en la BD actual, matched contra vistas.
   Requiere VIEW SERVER STATE.                                              */
const EJEC_DMV_SQL = `
SET NOCOUNT ON;
DECLARE @cutoff datetime2 = DATEADD(day, -@days, GETDATE());

/* ── 1) Procs y funciones: barato, sale directo de la DMV ── */
IF OBJECT_ID('tempdb..#res') IS NOT NULL DROP TABLE #res;
CREATE TABLE #res (objeto nvarchar(400) COLLATE DATABASE_DEFAULT,
                   tipoObjeto nvarchar(40) COLLATE DATABASE_DEFAULT,
                   ejecuciones bigint,
                   ultima datetime2);

INSERT INTO #res (objeto, tipoObjeto, ejecuciones, ultima)
SELECT
    ISNULL(OBJECT_SCHEMA_NAME(ps.object_id, ps.database_id), N'dbo')
      + N'.' + OBJECT_NAME(ps.object_id, ps.database_id),
    CASE ps.type WHEN 'P' THEN N'PROCEDURE' WHEN 'PC' THEN N'PROCEDURE'
                 WHEN 'FN' THEN N'FUNCTION' WHEN 'IF' THEN N'FUNCTION' WHEN 'TF' THEN N'FUNCTION'
                 ELSE ps.type END,
    ps.execution_count, ps.last_execution_time
FROM sys.dm_exec_procedure_stats ps
WHERE ps.database_id = DB_ID()
  AND ps.last_execution_time >= @cutoff;

/* ── 2) Materializar los textos del cache UNA vez en tabla temp ──
   Limitamos a TOP 800 queries mas ejecutadas de esta BD. Solo nos
   interesan las que mencionan 'view' o un punto de esquema; pero
   como el filtro de texto tambien cuesta, acotamos por volumen.    */
IF OBJECT_ID('tempdb..#q') IS NOT NULL DROP TABLE #q;
CREATE TABLE #q (id int IDENTITY PRIMARY KEY,
                 execution_count bigint,
                 last_execution_time datetime2,
                 txt nvarchar(max) COLLATE DATABASE_DEFAULT);

INSERT INTO #q (execution_count, last_execution_time, txt)
SELECT TOP 800
    qs.execution_count, qs.last_execution_time, LOWER(qt.text)
FROM sys.dm_exec_query_stats qs
CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) qt
WHERE qs.last_execution_time >= @cutoff
  AND qt.dbid = DB_ID()
ORDER BY qs.execution_count DESC;   -- priorizar las mas ejecutadas

/* ── 3) Solo las vistas que aparezcan; iteramos por vista (barato:
   una pasada de LIKE por vista sobre 1500 filas indexadas) ── */
INSERT INTO #res (objeto, tipoObjeto, ejecuciones, ultima)
SELECT
    s.name + N'.' + v.name,
    N'VIEW',
    SUM(q.execution_count),
    MAX(q.last_execution_time)
FROM sys.views v
JOIN sys.schemas s ON s.schema_id = v.schema_id
JOIN #q q
  ON q.txt LIKE N'%' + LOWER(s.name) + N'.' + LOWER(v.name) + N'%'
GROUP BY s.name, v.name;

/* ── 4) Resultado ── */
SELECT TOP 20 objeto, tipoObjeto, ejecuciones, ultima
FROM #res
WHERE ejecuciones > 0
ORDER BY ejecuciones DESC;

DROP TABLE #q;
DROP TABLE #res;
`;


/* ── /objetos/ejecuciones?instance=X&db=Y&source=qs|dmv&range=day|week|month
   Devuelve top 20 objetos por ejecuciones, con porcentaje relativo al total. */
app.get('/objetos/ejecuciones', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const dbName   = (req.query.db       || '').toString();
  const source   = (req.query.source   || 'qs').toString();
  const range    = (req.query.range    || 'week').toString();
  const nocache  = req.query.nocache === '1';

  if (!instName || !dbName) {
    return res.status(400).json({ error: 'Faltan parametros: instance y db son requeridos.' });
  }
  if (!['qs','dmv'].includes(source)) {
    return res.status(400).json({ error: 'source debe ser "qs" (Query Store) o "dmv" (real-time cache).' });
  }

  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  const days = { day:1, week:7, month:30 }[range] || 7;
  const cacheKey = `execs::${instName}::${dbName}::${source}::${range}`;
  if (!nocache) {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const started = Date.now();
  try {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    /* Esta query recorre el plan cache: darle mas margen que el default */
    reqQ.timeout = Math.max(QUERY_TIMEOUT_MS, 90000);
    reqQ.input('days', sql.Int, days);
    const query = `USE [${dbName.replace(/]/g,']]')}]; ` +
                  (source === 'qs' ? EJEC_QS_SQL : EJEC_DMV_SQL);
    const r = await reqQ.query(query);

    /* Deteccion de estado QS_DISABLED */
    if (source === 'qs' && r.recordset.length === 1
        && (r.recordset[0].objeto === null || r.recordset[0].objeto === '')
        && r.recordset[0].estado !== 'OK') {
      const payload = {
        instance: instName, db: dbName, source, range, days,
        queryStoreEnabled: false,
        queryStoreState: r.recordset[0].estado || 'DISABLED',
        items: [], total: 0, elapsedMs: Date.now() - started
      };
      cacheSet(cacheKey, payload);
      return res.json({ ...payload, cached: false });
    }

    const items = r.recordset.map(row => ({
      objeto: row.objeto,
      tipoObjeto: mapType(row.tipoObjeto),
      rawTipo: row.tipoObjeto,
      ejecuciones: Number(row.ejecuciones) || 0,
      ultima: row.ultima ? new Date(row.ultima).toISOString() : null
    })).filter(x => x.ejecuciones > 0);

    const total = items.reduce((s, x) => s + x.ejecuciones, 0);
    const withPct = items.map(x => ({
      ...x, pct: total ? Math.round((x.ejecuciones / total) * 1000) / 10 : 0
    }));

    const payload = {
      instance: instName, db: dbName, source, range, days,
      queryStoreEnabled: source === 'qs' ? true : undefined,
      items: withPct, total, elapsedMs: Date.now() - started
    };
    cacheSet(cacheKey, payload);
    log('info', `/objetos/ejecuciones ${instName}[${dbName}] ${source}/${range} -> ${items.length} objs, ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });

  } catch (e) {
    log('error', `/objetos/ejecuciones ${instName}[${dbName}]: ${e.message}`);
    let msg = e.message;
    /* Traducir errores conocidos */
    if (/VIEW SERVER STATE/i.test(e.message)) {
      msg = 'Falta permiso VIEW SERVER STATE para audit_user. Corre fix_ejecuciones_perms.sql como sysadmin.';
    } else if (/query_store/i.test(e.message)) {
      msg = 'Error accediendo a Query Store. Verifica que este habilitado en la BD y que audit_user tenga VIEW DATABASE STATE.';
    }
    res.status(500).json({ error: msg });
  }
});

/* ── SQL: Bloqueos activos ───────────────────────────────────────────────
   Cruza dm_os_waiting_tasks (quien espera) con dm_exec_requests y
   dm_exec_sessions (quien bloquea y quien es bloqueado). Devuelve pares
   bloqueador → bloqueado con metricas de sesion. Filtra por BD opcional.  */
/* ── SQL: Tamaño de cada BD ───────────────────────────────────────────────
   Recorre sys.master_files (no requiere entrar a cada BD) sumando el tamaño
   de archivos de datos (ROWS) y log (LOG) por base. Para el espacio USADO
   real dentro de cada archivo se necesita entrar a la BD; aqui damos el
   tamaño ASIGNADO en disco, que es lo que ocupa el archivo .mdf/.ldf.      */
const TAMANOS_SQL = `
SET NOCOUNT ON;
SELECT
    DB_NAME(mf.database_id) COLLATE DATABASE_DEFAULT AS baseDatos,
    d.state_desc  COLLATE DATABASE_DEFAULT AS estado,
    d.recovery_model_desc COLLATE DATABASE_DEFAULT AS modeloRecuperacion,
    CAST(SUM(CASE WHEN mf.type = 0 THEN mf.size END) * 8.0 / 1024 AS decimal(18,2)) AS datosMb,
    CAST(SUM(CASE WHEN mf.type = 1 THEN mf.size END) * 8.0 / 1024 AS decimal(18,2)) AS logMb,
    CAST(SUM(mf.size) * 8.0 / 1024 AS decimal(18,2))                                AS totalMb,
    COUNT(CASE WHEN mf.type = 0 THEN 1 END) AS archivosDatos,
    COUNT(CASE WHEN mf.type = 1 THEN 1 END) AS archivosLog,
    d.create_date AS fechaCreacion,
    d.compatibility_level AS nivelCompat
FROM sys.master_files mf
JOIN sys.databases d ON d.database_id = mf.database_id
GROUP BY mf.database_id, d.state_desc, d.recovery_model_desc, d.create_date, d.compatibility_level
ORDER BY totalMb DESC;
`;

/* ── /tamanos?instance=X : tamaño de todas las BDs de la instancia ────── */
app.get('/tamanos', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const nocache  = req.query.nocache === '1';

  if (!instName) return res.status(400).json({ error: 'Falta el parametro instance.' });
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  const cacheKey = `tamanos::${instName}`;
  if (!nocache) {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const started = Date.now();
  try {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = QUERY_TIMEOUT_MS;
    const r = await reqQ.query(TAMANOS_SQL);

    /* Excluir BDs de sistema del conteo principal (opcional: marcarlas) */
    const sysDbs = new Set(['master','model','msdb','tempdb']);
    const items = r.recordset.map(row => ({
      baseDatos:          row.baseDatos,
      estado:             row.estado,
      modeloRecuperacion: row.modeloRecuperacion,
      datosMb:            Number(row.datosMb) || 0,
      logMb:              Number(row.logMb)   || 0,
      totalMb:            Number(row.totalMb) || 0,
      archivosDatos:      row.archivosDatos,
      archivosLog:        row.archivosLog,
      fechaCreacion:      row.fechaCreacion ? new Date(row.fechaCreacion).toISOString() : null,
      nivelCompat:        row.nivelCompat,
      esSistema:          sysDbs.has((row.baseDatos||'').toLowerCase()),
    }));

    const totalMb    = items.reduce((s,x)=>s+x.totalMb, 0);
    const totalDatos = items.reduce((s,x)=>s+x.datosMb, 0);
    const totalLog   = items.reduce((s,x)=>s+x.logMb, 0);
    const userDbs    = items.filter(x=>!x.esSistema);

    const payload = {
      instance: instName,
      items, total: items.length,
      totalMb, totalDatos, totalLog,
      totalUserDbs: userDbs.length,
      elapsedMs: Date.now() - started,
      ts: new Date().toISOString()
    };
    cacheSet(cacheKey, payload);
    log('info', `/tamanos ${instName} -> ${items.length} BDs, ${(totalMb/1024).toFixed(1)} GB, ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });

  } catch (e) {
    log('error', `/tamanos ${instName}: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── SQL: Top tablas más pesadas de UNA BD ────────────────────────────────
   Usa sys.dm_db_partition_stats (rápido, no requiere sp_spaceused por tabla).
   Distingue datos (IN_ROW+LOB+OVERFLOW de heap/clustered index id<=1),
   índices (index_id>1), y espacio reservado vs usado (sin_usar = res-used). */
const TABLAS_SQL = `
SET NOCOUNT ON;

;WITH ps AS (
    SELECT
        p.object_id,
        SUM(CASE WHEN p.index_id IN (0,1) THEN p.[rows] ELSE 0 END) AS filas,
        SUM(a.total_pages)     AS total_pages,
        SUM(a.used_pages)      AS used_pages,
        SUM(CASE WHEN p.index_id IN (0,1)   -- heap o clustered = datos
                 THEN a.data_pages ELSE 0 END) AS data_pages
    FROM sys.partitions p
    JOIN sys.allocation_units a ON a.container_id = p.partition_id
    WHERE p.object_id > 100
    GROUP BY p.object_id
)
SELECT TOP 50
    s.name COLLATE DATABASE_DEFAULT AS esquema,
    t.name COLLATE DATABASE_DEFAULT AS tabla,
    ps.filas,
    CAST(ps.total_pages * 8.0 / 1024 AS decimal(18,2))                    AS totalMb,
    CAST(ps.used_pages  * 8.0 / 1024 AS decimal(18,2))                    AS usadoMb,
    CAST(ps.data_pages  * 8.0 / 1024 AS decimal(18,2))                    AS datosMb,
    CAST((ps.used_pages - ps.data_pages) * 8.0 / 1024 AS decimal(18,2))   AS indicesMb,
    CAST((ps.total_pages - ps.used_pages) * 8.0 / 1024 AS decimal(18,2))  AS sinUsarMb,
    t.create_date AS fechaCreacion
FROM ps
JOIN sys.tables  t ON t.object_id = ps.object_id
JOIN sys.schemas s ON s.schema_id = t.schema_id
ORDER BY ps.total_pages DESC;
`;

/* ── /tamanos/tablas?instance=X&db=Y : top 50 tablas más pesadas ──────── */
app.get('/tamanos/tablas', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const dbName   = (req.query.db || '').toString();
  const nocache  = req.query.nocache === '1';

  if (!instName || !dbName) {
    return res.status(400).json({ error: 'Faltan parametros: instance y db son requeridos.' });
  }
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  const cacheKey = `tablas::${instName}::${dbName}`;
  if (!nocache) {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const started = Date.now();
  try {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = QUERY_TIMEOUT_MS;
    const query = `USE [${dbName.replace(/]/g,']]')}]; ` + TABLAS_SQL;
    const r = await reqQ.query(query);

    const items = r.recordset.map(row => ({
      esquema:   row.esquema,
      tabla:     row.tabla,
      fullName:  `${row.esquema}.${row.tabla}`,
      filas:     Number(row.filas)     || 0,
      totalMb:   Number(row.totalMb)   || 0,
      usadoMb:   Number(row.usadoMb)   || 0,
      datosMb:   Number(row.datosMb)   || 0,
      indicesMb: Number(row.indicesMb) || 0,
      sinUsarMb: Number(row.sinUsarMb) || 0,
      fechaCreacion: row.fechaCreacion ? new Date(row.fechaCreacion).toISOString() : null,
    }));

    const payload = {
      instance: instName, db: dbName,
      items, total: items.length,
      totalMb: items.reduce((s,x)=>s+x.totalMb,0),
      elapsedMs: Date.now() - started,
      ts: new Date().toISOString()
    };
    cacheSet(cacheKey, payload);
    log('info', `/tamanos/tablas ${instName}[${dbName}] -> ${items.length} tablas, ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });

  } catch (e) {
    log('error', `/tamanos/tablas ${instName}[${dbName}]: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── /tamanos/porAnio?instance=X&db=Y&schema=S&table=T ────────────────────
   Detecta la columna de fecha de la tabla (misma priorización que el script
   de Ricardo) y devuelve el conteo de registros agrupado por año.
   El SQL de detección + GROUP BY YEAR() está parametrizado con QUOTENAME.   */
const DETECT_COL_SQL = `
SET NOCOUNT ON;
SELECT TOP 1 c.name AS col
FROM sys.columns c
JOIN sys.types tp ON c.user_type_id = tp.user_type_id
WHERE c.object_id = OBJECT_ID(@objName)
  AND tp.name IN ('datetime','datetime2','date','smalldatetime')
ORDER BY
    CASE
        WHEN LOWER(c.name) LIKE '%fecha%'     THEN 1
        WHEN LOWER(c.name) LIKE '%date%'      THEN 2
        WHEN LOWER(c.name) LIKE '%created%'   THEN 3
        WHEN LOWER(c.name) LIKE '%insert%'    THEN 4
        WHEN LOWER(c.name) LIKE '%registro%'  THEN 5
        WHEN LOWER(c.name) LIKE '%log%'       THEN 6
        WHEN LOWER(c.name) LIKE '%timestamp%' THEN 7
        ELSE 99
    END,
    c.column_id;
`;

app.get('/tamanos/porAnio', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const dbName   = (req.query.db || '').toString();
  const schema   = (req.query.schema || '').toString();
  const table    = (req.query.table || '').toString();
  if (!instName || !dbName || !schema || !table) {
    return res.status(400).json({ error: 'Faltan parametros: instance, db, schema, table.' });
  }
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  const cacheKey = `poranio::${instName}::${dbName}::${schema}.${table}`;
  if (req.query.nocache !== '1') {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const dbSafe  = dbName.replace(/]/g, ']]');
  const objName = `${schema}.${table}`;   // para OBJECT_ID
  const started = Date.now();
  try {
    const pool = await getPool(inst);

    const schemaSafe = schema.replace(/]/g, ']]');
    const tableSafe  = table.replace(/]/g, ']]');
    let yearSql, colInfo;

    /* ¿Hay una configuración explícita en fecha_relaciones.json?
       Si tiene joinTable -> es un JOIN. Si solo tiene dateColumn -> es
       una columna directa forzada (para cuando la detección auto elige mal
       o el nombre no matchea los patrones, ej. GHE_DATACREATION).          */
    const relCfg = buscarRelacionFecha(dbName, schema, table);

    let col = null;
    if (!relCfg) {
      /* Sin config: detectar la columna de fecha automáticamente */
      const q1 = pool.request(); q1.timeout = QUERY_TIMEOUT_MS;
      q1.input('objName', sql.NVarChar, objName);
      const rc = await q1.query(`USE [${dbSafe}];\n` + DETECT_COL_SQL);
      col = rc.recordset.length ? rc.recordset[0].col : null;
    }

    if (relCfg && !relCfg.joinTable) {
      /* ── CASO FORZADO: columna directa indicada en el JSON ── */
      col = relCfg.dateColumn;
    }

    if (col) {
      /* ── CASO A: columna de fecha propia (auto-detectada o forzada) ── */
      const colSafe = col.replace(/]/g, ']]');
      colInfo = { columnaFecha: col, viaRelacion: false };
      yearSql = `USE [${dbSafe}]; SET NOCOUNT ON;
        SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
        SELECT YEAR([${colSafe}]) AS anio, COUNT_BIG(*) AS registros
        FROM [${schemaSafe}].[${tableSafe}] WITH (NOLOCK)
        WHERE [${colSafe}] IS NOT NULL
          AND [${colSafe}] > '1900-01-01'
          AND [${colSafe}] <= GETDATE()
        GROUP BY YEAR([${colSafe}])
        ORDER BY anio
        OPTION (MAXDOP 0);`;
    } else {
      /* ── CASO B: sin columna propia → relación con JOIN configurada ── */
      const rel = relCfg;
      if (!rel) {
        const payload = { instance: instName, db: dbName, schema, table,
                          columnaFecha: null, serie: [], sinColumna: true,
                          elapsedMs: Date.now()-started };
        cacheSet(cacheKey, payload);
        return res.json({ ...payload, cached: false });
      }

      /* Parsear joinTable "esquema.tabla" y escapar todo con corchetes */
      const [jSch, jTbl] = (rel.joinTable.includes('.')
        ? rel.joinTable.split('.') : ['dbo', rel.joinTable])
        .map(s => s.replace(/[\[\]]/g,''));
      const jSchSafe = jSch.replace(/]/g, ']]');
      const jTblSafe = jTbl.replace(/]/g, ']]');
      const jLocalSafe  = (rel.joinLocal ||'').replace(/]/g, ']]');
      const jRemoteSafe = (rel.joinRemote||'').replace(/]/g, ']]');
      const jDateSafe   = (rel.dateColumn||'').replace(/]/g, ']]');

      if (!jLocalSafe || !jRemoteSafe || !jDateSafe) {
        return res.status(500).json({ error:
          `Relación mal configurada para ${objName}: faltan joinLocal/joinRemote/dateColumn.` });
      }

      colInfo = {
        columnaFecha: `${rel.joinTable}.${rel.dateColumn}`,
        viaRelacion: true,
        relacion: `${schema}.${table}.${rel.joinLocal} = ${rel.joinTable}.${rel.joinRemote}`
      };
      /* JOIN con la tabla de fecha; agrupa por año de la columna remota */
      yearSql = `USE [${dbSafe}]; SET NOCOUNT ON;
        SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
        SELECT YEAR(c.[${jDateSafe}]) AS anio, COUNT_BIG(*) AS registros
        FROM [${schemaSafe}].[${tableSafe}] d WITH (NOLOCK)
        INNER JOIN [${jSchSafe}].[${jTblSafe}] c WITH (NOLOCK)
          ON d.[${jLocalSafe}] = c.[${jRemoteSafe}]
        WHERE c.[${jDateSafe}] IS NOT NULL
          AND c.[${jDateSafe}] > '1900-01-01'
          AND c.[${jDateSafe}] <= GETDATE()
        GROUP BY YEAR(c.[${jDateSafe}])
        ORDER BY anio
        OPTION (MAXDOP 0);`;
    }

    /* Ejecutar el conteo (timeout alto para tablas grandes) */
    const q2 = pool.request(); q2.timeout = PORANIO_TIMEOUT_MS;
    const r2 = await q2.query(yearSql);

    const serie = r2.recordset.map(row => ({
      anio: row.anio, registros: Number(row.registros) || 0
    }));
    const total = serie.reduce((s,x)=>s+x.registros, 0);

    const payload = {
      instance: instName, db: dbName, schema, table,
      ...colInfo, serie, total, sinColumna: false,
      elapsedMs: Date.now() - started, ts: new Date().toISOString()
    };
    cacheSet(cacheKey, payload);
    log('info', `/tamanos/porAnio ${instName}[${dbName}] ${objName} ${colInfo.viaRelacion?'(vía relación)':'col='+colInfo.columnaFecha} -> ${serie.length} años, ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });

  } catch (e) {
    log('error', `/tamanos/porAnio ${instName}[${dbName}] ${objName}: ${e.message}`);
    let msg = e.message;
    if (/timeout/i.test(e.message)) {
      const secs = Math.round(PORANIO_TIMEOUT_MS/1000);
      msg = `La consulta excedió el tiempo límite (${secs}s). Puedes aumentarlo con `
          + `PORANIO_TIMEOUT_MS en el .env, o crear un índice sobre las columnas del JOIN/fecha.`;
    }
    res.status(500).json({ error: msg });
  }
});

/* ── SQL: Estado de backups por BD ────────────────────────────────────────
   Cruza sys.databases con msdb.dbo.backupset para el último backup de cada
   tipo (D=Full, I=Diff, L=Log). Calcula horas desde el último y clasifica
   el riesgo. Una BD FULL sin backup de log reciente es señal de alarma.    */
const BACKUPS_SQL = `
SET NOCOUNT ON;
;WITH ult AS (
    SELECT
        bs.database_name COLLATE DATABASE_DEFAULT AS bd,
        bs.type,
        MAX(bs.backup_finish_date) AS ultimo
    FROM msdb.dbo.backupset bs
    GROUP BY bs.database_name, bs.type
)
SELECT
    d.name COLLATE DATABASE_DEFAULT       AS baseDatos,
    d.state_desc COLLATE DATABASE_DEFAULT AS estado,
    d.recovery_model_desc COLLATE DATABASE_DEFAULT AS modeloRecuperacion,
    uf.ultimo AS ultimoFull,
    ud.ultimo AS ultimoDiff,
    ul.ultimo AS ultimoLog,
    DATEDIFF(hour, uf.ultimo, GETDATE()) AS horasFull,
    DATEDIFF(hour, ul.ultimo, GETDATE()) AS horasLog
FROM sys.databases d
LEFT JOIN ult uf ON uf.bd = d.name COLLATE DATABASE_DEFAULT AND uf.type = 'D'
LEFT JOIN ult ud ON ud.bd = d.name COLLATE DATABASE_DEFAULT AND ud.type = 'I'
LEFT JOIN ult ul ON ul.bd = d.name COLLATE DATABASE_DEFAULT AND ul.type = 'L'
WHERE d.database_id <> 2   -- excluir tempdb (nunca se respalda)
ORDER BY
    CASE WHEN uf.ultimo IS NULL THEN 0 ELSE 1 END,  -- sin full primero
    uf.ultimo ASC;
`;

app.get('/backups', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const nocache  = req.query.nocache === '1';
  if (!instName) return res.status(400).json({ error: 'Falta el parametro instance.' });
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  const cacheKey = `backups::${instName}`;
  if (!nocache) {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const started = Date.now();
  try {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = QUERY_TIMEOUT_MS;
    const r = await reqQ.query(BACKUPS_SQL);

    const items = r.recordset.map(row => {
      const esSistema = ['master','model','msdb'].includes((row.baseDatos||'').toLowerCase());
      /* Clasificar riesgo:
         - Sin full nunca => CRITICO
         - Full > 24h (o >7d para sistema) => ALERTA
         - FULL recovery + log > 4h => ALERTA (log crece sin control)
         - resto OK                                                     */
      let riesgo = 'OK', motivo = '';
      const hFull = row.horasFull, hLog = row.horasLog;
      const esFull = (row.modeloRecuperacion === 'FULL' || row.modeloRecuperacion === 'BULK_LOGGED');

      if (row.estado !== 'ONLINE') { riesgo = 'NA'; motivo = 'BD no online'; }
      else if (row.ultimoFull == null) { riesgo = 'CRITICO'; motivo = 'Nunca respaldada (sin FULL)'; }
      else if (hFull > (esSistema ? 168 : 24)) { riesgo = 'ALERTA'; motivo = `Último FULL hace ${hFull}h`; }
      else if (esFull && (row.ultimoLog == null || hLog > 4)) {
        riesgo = 'ALERTA';
        motivo = row.ultimoLog == null ? 'FULL recovery sin backup de LOG' : `Último LOG hace ${hLog}h`;
      }

      return {
        baseDatos: row.baseDatos, estado: row.estado,
        modeloRecuperacion: row.modeloRecuperacion,
        ultimoFull: row.ultimoFull ? new Date(row.ultimoFull).toISOString() : null,
        ultimoDiff: row.ultimoDiff ? new Date(row.ultimoDiff).toISOString() : null,
        ultimoLog:  row.ultimoLog  ? new Date(row.ultimoLog).toISOString()  : null,
        horasFull: hFull, horasLog: hLog,
        esSistema, riesgo, motivo,
      };
    });

    const payload = {
      instance: instName, items, total: items.length,
      criticos: items.filter(x=>x.riesgo==='CRITICO').length,
      alertas:  items.filter(x=>x.riesgo==='ALERTA').length,
      elapsedMs: Date.now() - started, ts: new Date().toISOString()
    };
    cacheSet(cacheKey, payload);
    log('info', `/backups ${instName} -> ${items.length} BDs (${payload.criticos} crit, ${payload.alertas} alerta), ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });
  } catch (e) {
    log('error', `/backups ${instName}: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── SQL: Índices faltantes y no usados ───────────────────────────────────
   FALTANTES: sys.dm_db_missing_index_* — sugerencias del optimizador con su
   "impact" estimado. NO USADOS: sys.dm_db_index_usage_stats — índices con
   muchas escrituras (mantenimiento) pero cero/pocas lecturas.               */
const INDICES_SQL = `
SET NOCOUNT ON;

/* ── Índices FALTANTES (top 25 por impacto) ── */
SELECT TOP 25
    'FALTANTE' AS categoria,
    DB_NAME(mid.database_id) COLLATE DATABASE_DEFAULT AS baseDatos,
    OBJECT_SCHEMA_NAME(mid.object_id, mid.database_id) COLLATE DATABASE_DEFAULT AS esquema,
    OBJECT_NAME(mid.object_id, mid.database_id) COLLATE DATABASE_DEFAULT AS tabla,
    NULL AS indice,
    CAST(migs.avg_total_user_cost * migs.avg_user_impact * (migs.user_seeks + migs.user_scans) AS decimal(18,2)) AS impacto,
    migs.user_seeks + migs.user_scans AS usos,
    CAST(migs.avg_user_impact AS decimal(5,1)) AS mejoraPct,
    ISNULL(mid.equality_columns,'') + CASE WHEN mid.inequality_columns IS NOT NULL THEN ', '+mid.inequality_columns ELSE '' END COLLATE DATABASE_DEFAULT AS columnas,
    ISNULL(mid.included_columns,'') COLLATE DATABASE_DEFAULT AS incluidas,
    NULL AS escrituras, NULL AS lecturas
FROM sys.dm_db_missing_index_details mid
JOIN sys.dm_db_missing_index_groups mig ON mig.index_handle = mid.index_handle
JOIN sys.dm_db_missing_index_group_stats migs ON migs.group_handle = mig.index_group_handle
WHERE mid.database_id = DB_ID()
ORDER BY impacto DESC;
`;

const INDICES_NOUSADOS_SQL = `
SET NOCOUNT ON;
/* ── Índices NO USADOS (más escrituras que lecturas) ── */
SELECT TOP 25
    'NO_USADO' AS categoria,
    DB_NAME() COLLATE DATABASE_DEFAULT AS baseDatos,
    s.name COLLATE DATABASE_DEFAULT AS esquema,
    t.name COLLATE DATABASE_DEFAULT AS tabla,
    i.name COLLATE DATABASE_DEFAULT AS indice,
    NULL AS impacto, NULL AS usos, NULL AS mejoraPct,
    NULL AS columnas, NULL AS incluidas,
    ISNULL(us.user_updates,0) AS escrituras,
    ISNULL(us.user_seeks,0) + ISNULL(us.user_scans,0) + ISNULL(us.user_lookups,0) AS lecturas
FROM sys.indexes i
JOIN sys.tables t ON t.object_id = i.object_id
JOIN sys.schemas s ON s.schema_id = t.schema_id
LEFT JOIN sys.dm_db_index_usage_stats us
       ON us.object_id = i.object_id AND us.index_id = i.index_id AND us.database_id = DB_ID()
WHERE i.type_desc <> 'HEAP'
  AND i.is_primary_key = 0
  AND i.is_unique_constraint = 0
  AND ISNULL(us.user_updates,0) > 100
  AND (ISNULL(us.user_seeks,0) + ISNULL(us.user_scans,0) + ISNULL(us.user_lookups,0)) = 0
ORDER BY escrituras DESC;
`;

app.get('/indices', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const dbName   = (req.query.db || '').toString();
  const nocache  = req.query.nocache === '1';
  if (!instName || !dbName) return res.status(400).json({ error: 'Faltan instance y db.' });
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  const cacheKey = `indices::${instName}::${dbName}`;
  if (!nocache) {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const started = Date.now();
  try {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = Math.max(QUERY_TIMEOUT_MS, 60000);  // 60s para BDs grandes
    /* Un solo USE + ambas queries → 2 recordsets en una sola conexión.
       Evita el problema de que el segundo request caiga en otra conexión
       del pool que quedó en otra BD (causa del "failed to cancel").      */
    const combined = `USE [${dbName.replace(/]/g,']]')}];\n`
                   + INDICES_SQL + '\n' + INDICES_NOUSADOS_SQL;
    const r = await reqQ.query(combined);

    /* mssql devuelve recordsets[] cuando hay múltiples SELECT */
    const rs = r.recordsets || [r.recordset];
    const rsFaltantes = rs[0] || [];
    const rsNoUsados  = rs[1] || [];

    const map = row => ({
      categoria: row.categoria, baseDatos: row.baseDatos,
      esquema: row.esquema, tabla: row.tabla,
      fullName: `${row.esquema}.${row.tabla}`,
      indice: row.indice,
      impacto: row.impacto != null ? Number(row.impacto) : null,
      usos: row.usos, mejoraPct: row.mejoraPct != null ? Number(row.mejoraPct) : null,
      columnas: row.columnas, incluidas: row.incluidas,
      escrituras: row.escrituras, lecturas: row.lecturas,
    });

    const faltantes = rsFaltantes.map(map);
    const noUsados  = rsNoUsados.map(map);

    const payload = {
      instance: instName, db: dbName,
      faltantes, noUsados,
      totalFaltantes: faltantes.length, totalNoUsados: noUsados.length,
      elapsedMs: Date.now() - started, ts: new Date().toISOString()
    };
    cacheSet(cacheKey, payload);
    log('info', `/indices ${instName}[${dbName}] -> ${faltantes.length} faltantes, ${noUsados.length} no usados, ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });
  } catch (e) {
    log('error', `/indices ${instName}[${dbName}]: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── /permisos/diff?a=NODO4&b=NODO5 : comparar permisos entre 2 instancias ─
   Reutiliza la logica de /permisos para ambas y calcula diferencias. La
   "firma" de un permiso ignora la instancia/IP: usuario|bd|objeto|permiso.  */
app.get('/permisos/diff', async (req, res) => {
  const a = (req.query.a || '').toString();
  const b = (req.query.b || '').toString();
  if (!a || !b)    return res.status(400).json({ error: 'Faltan parametros a y b (instancias a comparar).' });
  if (a === b)     return res.status(400).json({ error: 'Elige dos instancias distintas.' });
  const instA = INSTANCES.find(i => i.name === a);
  const instB = INSTANCES.find(i => i.name === b);
  if (!instA) return res.status(404).json({ error: `Instancia '${a}' no encontrada.` });
  if (!instB) return res.status(404).json({ error: `Instancia '${b}' no encontrada.` });

  const started = Date.now();
  try {
    /* Reusar el helper interno que ya arma los permisos de una instancia */
    const [rowsA, rowsB] = await Promise.all([
      queryInstance(instA),
      queryInstance(instB),
    ]);

    /* Firma que identifica un permiso independientemente del nodo */
    const firma = r => [r.usuario, r.baseDatos, r.objeto || '', r.rolBD || '',
                        r.tipoPermiso || '', r.estadoPermiso || ''].join('||');

    const mapA = new Map(), mapB = new Map();
    for (const r of rowsA) mapA.set(firma(r), r);
    for (const r of rowsB) mapB.set(firma(r), r);

    const soloA = [], soloB = [];
    for (const [k, r] of mapA) if (!mapB.has(k)) soloA.push(r);
    for (const [k, r] of mapB) if (!mapA.has(k)) soloB.push(r);

    /* Usuarios presentes en uno y no en otro (a nivel login) */
    const usersA = new Set(rowsA.map(r=>r.usuario));
    const usersB = new Set(rowsB.map(r=>r.usuario));
    const usuariosSoloA = [...usersA].filter(u=>!usersB.has(u));
    const usuariosSoloB = [...usersB].filter(u=>!usersA.has(u));

    const payload = {
      a, b,
      totalA: rowsA.length, totalB: rowsB.length,
      soloEnA: soloA, soloEnB: soloB,
      countSoloA: soloA.length, countSoloB: soloB.length,
      usuariosSoloA, usuariosSoloB,
      comunes: mapA.size - soloA.length,
      elapsedMs: Date.now() - started, ts: new Date().toISOString()
    };
    log('info', `/permisos/diff ${a} vs ${b} -> ${soloA.length} solo A, ${soloB.length} solo B, ${payload.elapsedMs} ms`);
    res.json(payload);
  } catch (e) {
    log('error', `/permisos/diff ${a} vs ${b}: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── /historico/crecimiento?instance=X&db=Y : evolución de tamaño ────────
   Lee AdmonDB.dbo.HistTamanoBD (poblada por el job diario).                */
/* ── Helper: pool del nodo repositorio de histórico ─────────────────────── */
async function getHistoricoPool() {
  const inst = INSTANCES.find(i => i.name === HISTORICO_INSTANCE);
  if (!inst) throw new Error(`Instancia repositorio '${HISTORICO_INSTANCE}' no está en INSTANCES.`);
  return getPool(inst);
}

/* ── /historico/crecimiento?nodo=X&db=Y&tabla=Z ──────────────────────────
   Lee de HistoricoDBA (central). Sin params: suma de toda la infraestructura.
   Con nodo: total de ese nodo. Con nodo+db: esa BD. Con nodo+db+tabla: tabla. */
app.get('/historico/crecimiento', async (req, res) => {
  const nodo  = (req.query.nodo  || req.query.instance || '').toString();
  const db    = (req.query.db    || '').toString();
  const tabla = (req.query.tabla || '').toString();

  try {
    /* Captura LOCAL por nodo: se lee del AdmonDB de la instancia seleccionada */
    if (!nodo) return res.status(400).json({ error: 'Selecciona una instancia.' });
    const inst = INSTANCES.find(i => i.name === nodo);
    if (!inst) return res.status(404).json({ error: `Instancia '${nodo}' no encontrada.` });
    const pool = await getPool(inst);
    const reqQ = pool.request(); reqQ.timeout = QUERY_TIMEOUT_MS;
    const H = `[AdmonDB]`;

    let q, unidad;
    if (tabla && db) {
      reqQ.input('db', sql.NVarChar, db);
      reqQ.input('tabla', sql.NVarChar, tabla);
      q = `USE ${H}; SET NOCOUNT ON;
        IF OBJECT_ID('dbo.HistTabla') IS NULL SELECT CAST(NULL AS date) AS fecha WHERE 1=0;
        ELSE SELECT fecha, total_mb, filas
             FROM dbo.HistTabla WHERE baseDatos=@db AND tabla=@tabla ORDER BY fecha;`;
      unidad = 'tabla';
    } else if (db) {
      reqQ.input('db', sql.NVarChar, db);
      q = `USE ${H}; SET NOCOUNT ON;
        IF OBJECT_ID('dbo.HistBD') IS NULL SELECT CAST(NULL AS date) AS fecha WHERE 1=0;
        ELSE SELECT fecha, total_mb, datos_mb, log_mb
             FROM dbo.HistBD WHERE baseDatos=@db ORDER BY fecha;`;
      unidad = 'bd';
    } else {
      q = `USE ${H}; SET NOCOUNT ON;
        IF OBJECT_ID('dbo.HistBD') IS NULL SELECT CAST(NULL AS date) AS fecha WHERE 1=0;
        ELSE SELECT fecha, SUM(total_mb) AS total_mb, SUM(datos_mb) AS datos_mb, SUM(log_mb) AS log_mb
             FROM dbo.HistBD GROUP BY fecha ORDER BY fecha;`;
      unidad = 'nodo';
    }

    const r = await reqQ.query(q);
    const serie = r.recordset.map(row => ({
      fecha: row.fecha ? new Date(row.fecha).toISOString().slice(0,10) : null,
      totalMb: Number(row.total_mb)||0,
      datosMb: row.datos_mb!=null ? Number(row.datos_mb) : null,
      logMb:   row.log_mb!=null   ? Number(row.log_mb)   : null,
      filas:   row.filas!=null    ? Number(row.filas)    : null,
    })).filter(x=>x.fecha);

    let crecimientoMb=0, mbPorDia=0, dias=0;
    if (serie.length>=2){
      const f=serie[0], l=serie[serie.length-1];
      crecimientoMb = l.totalMb - f.totalMb;
      dias = Math.max(1, (new Date(l.fecha)-new Date(f.fecha))/86400000);
      mbPorDia = crecimientoMb/dias;
    }
    res.json({ nodo:nodo||null, db:db||null, tabla:tabla||null, unidad,
               serie, puntos:serie.length, crecimientoMb, mbPorDia,
               sinDatos: serie.length===0 });
  } catch (e) {
    log('error', `/historico/crecimiento: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── /historico/porBd?instance=X : crecimiento desglosado por base de datos ─
   Para cada BD: primer y último tamaño del periodo, crecimiento y por día.   */
app.get('/historico/porBd', async (req, res) => {
  const nodo = (req.query.nodo || req.query.instance || '').toString();
  try {
    if (!nodo) return res.status(400).json({ error: 'Selecciona una instancia.' });
    const inst = INSTANCES.find(i => i.name === nodo);
    if (!inst) return res.status(404).json({ error: `Instancia '${nodo}' no encontrada.` });
    const pool = await getPool(inst);
    const reqQ = pool.request(); reqQ.timeout = QUERY_TIMEOUT_MS;
    const q = `USE [AdmonDB]; SET NOCOUNT ON;
      IF OBJECT_ID('dbo.HistBD') IS NULL
        SELECT CAST(NULL AS sysname) AS baseDatos WHERE 1=0;
      ELSE
      WITH r AS (
        SELECT baseDatos, fecha, total_mb,
               ROW_NUMBER() OVER (PARTITION BY baseDatos ORDER BY fecha ASC)  AS rn_a,
               ROW_NUMBER() OVER (PARTITION BY baseDatos ORDER BY fecha DESC) AS rn_d,
               COUNT(*)     OVER (PARTITION BY baseDatos) AS n,
               MIN(fecha)   OVER (PARTITION BY baseDatos) AS f0,
               MAX(fecha)   OVER (PARTITION BY baseDatos) AS f1
        FROM dbo.HistBD)
      SELECT baseDatos,
             MAX(CASE WHEN rn_a=1 THEN total_mb END) AS primera_mb,
             MAX(CASE WHEN rn_d=1 THEN total_mb END) AS ultima_mb,
             MIN(f0) AS primera, MAX(f1) AS ultima, MAX(n) AS puntos
      FROM r GROUP BY baseDatos ORDER BY (MAX(CASE WHEN rn_d=1 THEN total_mb END) - MAX(CASE WHEN rn_a=1 THEN total_mb END)) DESC;`;
    const r = await reqQ.query(q);
    const items = (r.recordset || []).filter(x => x.baseDatos).map(row => {
      const ult = Number(row.ultima_mb) || 0, pri = Number(row.primera_mb) || 0;
      const crecimientoMb = ult - pri;
      const dias = (row.primera && row.ultima)
        ? Math.max(1, (new Date(row.ultima) - new Date(row.primera)) / 86400000) : 1;
      return {
        baseDatos: row.baseDatos,
        actualMb: ult, primeraMb: pri, crecimientoMb,
        mbPorDia: crecimientoMb / dias,
        pct: pri > 0 ? (crecimientoMb / pri * 100) : null,
        puntos: Number(row.puntos) || 0,
        primera: row.primera ? new Date(row.primera).toISOString().slice(0, 10) : null,
        ultima:  row.ultima  ? new Date(row.ultima).toISOString().slice(0, 10)  : null,
      };
    });
    res.json({ nodo, items, total: items.length, sinDatos: items.length === 0 });
  } catch (e) {
    log('error', `/historico/porBd: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── /historico/topTablas?nodo=X&db=Y : tablas con más crecimiento ──────── */
app.get('/historico/topTablas', async (req, res) => {
  const nodo = (req.query.nodo || '').toString();
  const db   = (req.query.db || '').toString();
  if (!nodo || !db) return res.status(400).json({ error: 'Faltan nodo y db.' });
  try {
    const inst = INSTANCES.find(i => i.name === nodo);
    if (!inst) return res.status(404).json({ error: `Instancia '${nodo}' no encontrada.` });
    const pool = await getPool(inst);
    const reqQ = pool.request(); reqQ.timeout = QUERY_TIMEOUT_MS;
    reqQ.input('db', sql.NVarChar, db);
    const H = `[AdmonDB]`;
    /* Compara primer y último snapshot de cada tabla en el rango disponible */
    const q = `USE ${H}; SET NOCOUNT ON;
      IF OBJECT_ID('dbo.HistTabla') IS NULL SELECT CAST(NULL AS sysname) AS tabla WHERE 1=0;
      ELSE
      ;WITH x AS (
        SELECT esquema, tabla,
          FIRST_VALUE(total_mb) OVER (PARTITION BY esquema,tabla ORDER BY fecha) AS mb_ini,
          LAST_VALUE(total_mb)  OVER (PARTITION BY esquema,tabla ORDER BY fecha
                                      ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS mb_fin,
          FIRST_VALUE(filas) OVER (PARTITION BY esquema,tabla ORDER BY fecha) AS filas_ini,
          LAST_VALUE(filas)  OVER (PARTITION BY esquema,tabla ORDER BY fecha
                                   ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS filas_fin,
          MIN(fecha) OVER (PARTITION BY esquema,tabla) AS f_ini,
          MAX(fecha) OVER (PARTITION BY esquema,tabla) AS f_fin
        FROM dbo.HistTabla WHERE baseDatos=@db
      )
      SELECT DISTINCT TOP 20 esquema, tabla, mb_ini, mb_fin,
             (mb_fin-mb_ini) AS delta_mb, filas_ini, filas_fin,
             (filas_fin-filas_ini) AS delta_filas, f_ini, f_fin
      FROM x ORDER BY (mb_fin-mb_ini) DESC;`;
    const r = await reqQ.query(q);
    const items = r.recordset.filter(x=>x.tabla).map(row=>({
      esquema: row.esquema, tabla: row.tabla,
      fullName: `${row.esquema}.${row.tabla}`,
      mbIni: Number(row.mb_ini)||0, mbFin: Number(row.mb_fin)||0,
      deltaMb: Number(row.delta_mb)||0,
      filasIni: Number(row.filas_ini)||0, filasFin: Number(row.filas_fin)||0,
      deltaFilas: Number(row.delta_filas)||0,
      fIni: row.f_ini ? new Date(row.f_ini).toISOString().slice(0,10) : null,
      fFin: row.f_fin ? new Date(row.f_fin).toISOString().slice(0,10) : null,
    }));
    res.json({ nodo, db, items, total: items.length, sinDatos: items.length===0 });
  } catch (e) {
    log('error', `/historico/topTablas: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── /historico/nodos : nodos con datos en el histórico ─────────────────── */
app.get('/historico/nodos', async (_req, res) => {
  try {
    const pool = await getHistoricoPool();
    const reqQ = pool.request(); reqQ.timeout = QUERY_TIMEOUT_MS;
    const H = `[${HISTORICO_DB.replace(/]/g,']]')}]`;
    const q = `USE ${H}; SET NOCOUNT ON;
      IF OBJECT_ID('dbo.HistBD') IS NULL SELECT CAST(NULL AS sysname) AS nodo WHERE 1=0;
      ELSE SELECT nodo, COUNT(DISTINCT fecha) AS dias, MAX(fecha) AS ultima
           FROM dbo.HistBD GROUP BY nodo ORDER BY nodo;`;
    const r = await reqQ.query(q);
    const nodos = r.recordset.filter(x=>x.nodo).map(x=>({
      nodo:x.nodo, dias:x.dias, ultima:x.ultima?new Date(x.ultima).toISOString().slice(0,10):null }));
    res.json({ nodos, sinDatos: nodos.length===0 });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

/* ── /historico/bloqueos?instance=X&horas=24 : bloqueos capturados ──────── */
app.get('/historico/bloqueos', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const horas    = Math.min(720, Math.max(1, parseInt(req.query.horas||'24',10)));
  if (!instName) return res.status(400).json({ error: 'Falta instance.' });
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  try {
    const pool = await getPool(inst);
    const reqQ = pool.request(); reqQ.timeout = QUERY_TIMEOUT_MS;
    reqQ.input('horas', sql.Int, horas);
    const q = `USE [AdmonDB]; SET NOCOUNT ON;
      IF OBJECT_ID('dbo.HistBloqueos') IS NULL
        SELECT TOP 0 CAST(NULL AS datetime2) AS capturado;
      ELSE
        SELECT TOP 500
          capturado, bloqueado_spid, bloqueado_login COLLATE DATABASE_DEFAULT AS bloqueado_login,
          bloqueado_bd COLLATE DATABASE_DEFAULT AS bloqueado_bd,
          tipo_espera COLLATE DATABASE_DEFAULT AS tipo_espera, tiempo_ms,
          bloqueador_spid, bloqueador_login COLLATE DATABASE_DEFAULT AS bloqueador_login,
          bloqueado_sql COLLATE DATABASE_DEFAULT AS bloqueado_sql
        FROM dbo.HistBloqueos
        WHERE capturado >= DATEADD(hour, -@horas, SYSDATETIME())
        ORDER BY capturado DESC;`;
    const r = await reqQ.query(q);
    const items = r.recordset.filter(x=>x.capturado).map(row => ({
      capturado: new Date(row.capturado).toISOString(),
      bloqueadoSpid: row.bloqueado_spid, bloqueadoLogin: row.bloqueado_login,
      bloqueadoBd: row.bloqueado_bd, tipoEspera: row.tipo_espera, tiempoMs: row.tiempo_ms,
      bloqueadorSpid: row.bloqueador_spid, bloqueadorLogin: row.bloqueador_login,
      bloqueadoSql: (row.bloqueado_sql||'').slice(0,300),
    }));
    res.json({ instance: instName, horas, items, total: items.length,
               sinDatos: items.length===0 });
  } catch (e) {
    log('error', `/historico/bloqueos ${instName}: ${e.message}`);
    res.status(500).json({ error: e.message });
  }
});

/* ── SQL: Sesiones activas ────────────────────────────────────────────────
   Muestra requests en ejecución + sesiones con transacción abierta. Cruza
   dm_exec_requests con dm_exec_sessions y el texto del batch. Excluye la
   propia sesión y las de sistema (session_id <= 50 sin request).           */
const SESIONES_SQL = `
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT
    s.session_id                              AS spid,
    s.login_name    COLLATE DATABASE_DEFAULT  AS login,
    s.host_name     COLLATE DATABASE_DEFAULT  AS host,
    s.program_name  COLLATE DATABASE_DEFAULT  AS programa,
    DB_NAME(ISNULL(r.database_id, s.database_id)) COLLATE DATABASE_DEFAULT AS baseDatos,
    s.status        COLLATE DATABASE_DEFAULT  AS estadoSesion,
    r.status        COLLATE DATABASE_DEFAULT  AS estadoRequest,
    r.command       COLLATE DATABASE_DEFAULT  AS comando,
    r.wait_type     COLLATE DATABASE_DEFAULT  AS tipoEspera,
    r.blocking_session_id                     AS bloqueadoPor,
    r.cpu_time                                AS cpuMs,
    r.total_elapsed_time                      AS elapsedMs,
    r.reads                                   AS lecturas,
    r.writes                                  AS escrituras,
    r.logical_reads                           AS lecturasLogicas,
    s.memory_usage * 8                        AS memoriaKb,
    r.percent_complete                        AS pctCompleto,
    r.open_transaction_count                  AS transAbiertas,
    s.last_request_start_time                 AS ultimaPeticion,
    SUBSTRING(qt.text, (r.statement_start_offset/2)+1,
        ((CASE r.statement_end_offset WHEN -1 THEN DATALENGTH(qt.text)
              ELSE r.statement_end_offset END - r.statement_start_offset)/2)+1)
        COLLATE DATABASE_DEFAULT AS sqlText
FROM sys.dm_exec_sessions s
LEFT JOIN sys.dm_exec_requests r ON r.session_id = s.session_id
OUTER APPLY sys.dm_exec_sql_text(r.sql_handle) qt
WHERE s.session_id <> @@SPID
  AND s.is_user_process = 1
  AND (r.session_id IS NOT NULL           -- tiene request activo
       OR s.open_transaction_count > 0     -- o transaccion abierta idle
       OR @soloActivas = 0)                -- o mostrar todas
  @dbfilter
ORDER BY
    CASE WHEN r.session_id IS NOT NULL THEN 0 ELSE 1 END,  -- activos primero
    r.cpu_time DESC;
`;

app.get('/sesiones', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const dbName   = (req.query.db || '').toString();
  const soloActivas = req.query.todas === '1' ? 0 : 1;
  if (!instName) return res.status(400).json({ error: 'Falta el parametro instance.' });
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  /* Tiempo real: cache muy corto */
  const cacheKey = `sesiones::${instName}::${dbName||'ALL'}::${soloActivas}`;
  if (req.query.nocache !== '1') {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const started = Date.now();
  try {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = QUERY_TIMEOUT_MS;
    reqQ.input('soloActivas', sql.Int, soloActivas);
    let sqlText = SESIONES_SQL;
    if (dbName) {
      reqQ.input('db', sql.NVarChar, dbName);
      sqlText = sqlText.replace('@dbfilter',
        'AND DB_NAME(ISNULL(r.database_id, s.database_id)) = @db COLLATE DATABASE_DEFAULT');
    } else {
      sqlText = sqlText.replace('@dbfilter', '');
    }
    const r = await reqQ.query(sqlText);

    const items = r.recordset.map(row => ({
      spid: row.spid, login: row.login, host: row.host, programa: row.programa,
      baseDatos: row.baseDatos, estadoSesion: row.estadoSesion, estadoRequest: row.estadoRequest,
      comando: row.comando, tipoEspera: row.tipoEspera, bloqueadoPor: row.bloqueadoPor,
      cpuMs: row.cpuMs, elapsedMs: row.elapsedMs,
      lecturas: row.lecturas, escrituras: row.escrituras, lecturasLogicas: row.lecturasLogicas,
      memoriaKb: row.memoriaKb, pctCompleto: row.pctCompleto,
      transAbiertas: row.transAbiertas,
      ultimaPeticion: row.ultimaPeticion ? new Date(row.ultimaPeticion).toISOString() : null,
      sqlText: (row.sqlText||'').trim().slice(0, 600),
      activa: row.estadoRequest != null,
    }));

    const payload = {
      instance: instName, db: dbName||null, items, total: items.length,
      activas: items.filter(x=>x.activa).length,
      elapsedMs: Date.now() - started, ts: new Date().toISOString()
    };
    cacheSetTtl(cacheKey, payload, 3);
    log('info', `/sesiones ${instName}${dbName?'['+dbName+']':''} -> ${items.length} sesiones, ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });
  } catch (e) {
    log('error', `/sesiones ${instName}: ${e.message}`);
    let msg = e.message;
    if (/VIEW SERVER STATE/i.test(e.message)) msg = 'Falta VIEW SERVER STATE para audit_user.';
    res.status(500).json({ error: msg });
  }
});

const BLOQUEOS_SQL = `
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

SELECT
    /* ── Sesion BLOQUEADA (la victima que espera) ── */
    wt.session_id                             AS bloqueado_spid,
    sBlocked.login_name COLLATE DATABASE_DEFAULT      AS bloqueado_login,
    sBlocked.host_name  COLLATE DATABASE_DEFAULT      AS bloqueado_host,
    DB_NAME(rBlocked.database_id) COLLATE DATABASE_DEFAULT AS bloqueado_bd,
    wt.wait_type        COLLATE DATABASE_DEFAULT      AS tipo_espera,
    wt.wait_duration_ms                       AS tiempo_bloqueado_ms,
    wt.resource_description COLLATE DATABASE_DEFAULT  AS recurso,
    rBlocked.status     COLLATE DATABASE_DEFAULT      AS estado_request,
    rBlocked.cpu_time                         AS bloqueado_cpu_ms,
    rBlocked.total_elapsed_time               AS bloqueado_elapsed_ms,
    rBlocked.granted_query_memory * 8         AS bloqueado_mem_kb,
    SUBSTRING(qtBlocked.text, (rBlocked.statement_start_offset/2)+1,
        ((CASE rBlocked.statement_end_offset WHEN -1
              THEN DATALENGTH(qtBlocked.text)
              ELSE rBlocked.statement_end_offset END
          - rBlocked.statement_start_offset)/2)+1) COLLATE DATABASE_DEFAULT AS bloqueado_sql,

    /* ── Sesion BLOQUEADORA (la que causa el bloqueo) ── */
    wt.blocking_session_id                    AS bloqueador_spid,
    sBlocker.login_name COLLATE DATABASE_DEFAULT      AS bloqueador_login,
    sBlocker.host_name  COLLATE DATABASE_DEFAULT      AS bloqueador_host,
    sBlocker.cpu_time                         AS bloqueador_cpu_ms,
    sBlocker.memory_usage * 8                 AS bloqueador_mem_kb,
    sBlocker.status     COLLATE DATABASE_DEFAULT      AS bloqueador_estado,
    ISNULL(qtBlocker.text, N'(sin request activo — sesion idle con transaccion abierta)')
        COLLATE DATABASE_DEFAULT              AS bloqueador_sql

FROM sys.dm_os_waiting_tasks wt
JOIN sys.dm_exec_sessions sBlocked
     ON sBlocked.session_id = wt.session_id
LEFT JOIN sys.dm_exec_requests rBlocked
     ON rBlocked.session_id = wt.session_id
OUTER APPLY sys.dm_exec_sql_text(rBlocked.sql_handle) qtBlocked
LEFT JOIN sys.dm_exec_sessions sBlocker
     ON sBlocker.session_id = wt.blocking_session_id
OUTER APPLY (
    SELECT text FROM sys.dm_exec_sql_text(
        (SELECT r2.sql_handle FROM sys.dm_exec_requests r2
         WHERE r2.session_id = wt.blocking_session_id)
    )
) qtBlocker
WHERE wt.blocking_session_id IS NOT NULL
  AND wt.blocking_session_id <> wt.session_id
  AND wt.blocking_session_id > 0
  @dbfilter
ORDER BY wt.wait_duration_ms DESC;
`;

app.get('/bloqueos', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  const dbName   = (req.query.db || '').toString();   // opcional
  const nocache  = req.query.nocache === '1';

  if (!instName) {
    return res.status(400).json({ error: 'Falta el parametro instance.' });
  }
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  /* Los bloqueos son en tiempo real: cache muy corto (5s) o sin cache */
  const cacheKey = `bloqueos::${instName}::${dbName||'ALL'}`;
  if (!nocache) {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const started = Date.now();
  try {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = QUERY_TIMEOUT_MS;

    /* Filtro opcional por BD: se inyecta en el WHERE */
    let sqlText = BLOQUEOS_SQL;
    if (dbName) {
      reqQ.input('db', sql.NVarChar, dbName);
      sqlText = sqlText.replace('@dbfilter',
        'AND DB_NAME(rBlocked.database_id) = @db COLLATE DATABASE_DEFAULT');
    } else {
      sqlText = sqlText.replace('@dbfilter', '');
    }

    const r = await reqQ.query(sqlText);

    const items = r.recordset.map(row => ({
      bloqueadoSpid:    row.bloqueado_spid,
      bloqueadoLogin:   row.bloqueado_login,
      bloqueadoHost:    row.bloqueado_host,
      bloqueadoBd:      row.bloqueado_bd,
      tipoEspera:       row.tipo_espera,
      tiempoBloqueadoMs:row.tiempo_bloqueado_ms,
      recurso:          row.recurso,
      estadoRequest:    row.estado_request,
      bloqueadoCpuMs:   row.bloqueado_cpu_ms,
      bloqueadoElapsedMs:row.bloqueado_elapsed_ms,
      bloqueadoMemKb:   row.bloqueado_mem_kb,
      bloqueadoSql:     (row.bloqueado_sql||'').trim().slice(0, 800),
      bloqueadorSpid:   row.bloqueador_spid,
      bloqueadorLogin:  row.bloqueador_login,
      bloqueadorHost:   row.bloqueador_host,
      bloqueadorCpuMs:  row.bloqueador_cpu_ms,
      bloqueadorMemKb:  row.bloqueador_mem_kb,
      bloqueadorEstado: row.bloqueador_estado,
      bloqueadorSql:    (row.bloqueador_sql||'').trim().slice(0, 800),
    }));

    /* Resolver SPID -> usuario de la app (Siesa, etc.) si hay config */
    const spids = items.flatMap(x => [x.bloqueadorSpid, x.bloqueadoSpid]);
    const umap = await resolverUsuariosApp(pool, instName, spids);
    if (Object.keys(umap).length) items.forEach(x => {
      const b = umap[x.bloqueadorSpid]; if (b) { x.bloqueadorUsuarioApp = b.usuario; x.bloqueadorHostApp = b.host; }
      const a = umap[x.bloqueadoSpid];  if (a) { x.bloqueadoUsuarioApp = a.usuario;  x.bloqueadoHostApp = a.host; }
    });

    const payload = {
      instance: instName, db: dbName || null,
      items, total: items.length,
      elapsedMs: Date.now() - started,
      ts: new Date().toISOString()
    };
    cacheSetTtl(cacheKey, payload, 5);   // TTL corto: 5 segundos
    log('info', `/bloqueos ${instName}${dbName?'['+dbName+']':''} -> ${items.length} bloqueos, ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });

  } catch (e) {
    log('error', `/bloqueos ${instName}: ${e.message}`);
    let msg = e.message;
    if (/VIEW SERVER STATE/i.test(e.message)) {
      msg = 'Falta permiso VIEW SERVER STATE para audit_user. Corre fix_ejecuciones_perms.sql como sysadmin.';
    }
    res.status(500).json({ error: msg });
  }
});

app.get('/permisos', async (req, res) => {
  if (!INSTANCES.length) {
    return res.status(503).json({
      error: 'No hay instancias configuradas.', data: [], errors: [], total: 0,
    });
  }

  const filter  = (req.query.instance || 'ALL').toString();
  const nocache = req.query.nocache === '1' || req.query.nocache === 'true';
  const targets = filter === 'ALL' ? INSTANCES : INSTANCES.filter(i => i.name === filter);

  if (!targets.length) {
    return res.status(404).json({
      error: `Instancia '${filter}' no encontrada`,
      data: [], errors: [], total: 0,
    });
  }

  const cacheKey = `permisos::${filter}`;
  if (!nocache) {
    const hit = cacheGet(cacheKey);
    if (hit) {
      log('info', `GET /permisos instancia=${filter} -> CACHE HIT (${hit.data.total} filas)`);
      return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
    }
  }

  const t0 = Date.now();
  log('info', `GET /permisos instancia=${filter} -> consultando...`);
  const results = await Promise.allSettled(targets.map(queryInstance));

  const all = [];
  const errors = [];

  results.forEach((r, idx) => {
    const inst = targets[idx];
    if (r.status === 'fulfilled') {
      all.push(...r.value.rows);
      for (const dbErr of r.value.dbErrors) {
        errors.push({ instance: inst.name, db: dbErr.db, error: dbErr.error });
      }
    } else {
      const msg = r.reason?.message || String(r.reason);
      errors.push({ instance: inst.name, error: msg });
      log('error', `${inst.name}: ${msg}`);
    }
  });

  const data = all.map((row, i) => ({ id: `r${Date.now()}_${i}`, ...row }));
  const payload = {
    total: data.length,
    errors,
    elapsedMs: Date.now() - t0,
    data,
  };

  if (errors.length === 0 || data.length > 0) cacheSet(cacheKey, payload);

  log('info', `  -> ${data.length} filas, ${errors.length} errores, ${payload.elapsedMs} ms`);
  res.json({ ...payload, cached: false });
});

/* ── /alertas/bloqueos?min=30 : bloqueos prolongados en TODAS las instancias ─
   Usado por el modal de la app. Devuelve solo bloqueos cuya espera supera
   @min minutos (default 30).                                                  */
const ALERTA_BLOQUEOS_SQL = `
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
SELECT
    wt.session_id                              AS bloqueado_spid,
    sB.login_name  COLLATE DATABASE_DEFAULT    AS bloqueado_login,
    DB_NAME(rB.database_id) COLLATE DATABASE_DEFAULT AS bd,
    wt.wait_duration_ms                        AS ms,
    wt.blocking_session_id                     AS bloqueador_spid,
    sK.login_name  COLLATE DATABASE_DEFAULT    AS bloqueador_login
FROM sys.dm_os_waiting_tasks wt
JOIN sys.dm_exec_sessions sB ON sB.session_id = wt.session_id
LEFT JOIN sys.dm_exec_requests rB ON rB.session_id = wt.session_id
LEFT JOIN sys.dm_exec_sessions sK ON sK.session_id = wt.blocking_session_id
WHERE wt.blocking_session_id IS NOT NULL
  AND wt.blocking_session_id <> wt.session_id
  AND wt.blocking_session_id > 0
  AND wt.wait_duration_ms >= @ms
ORDER BY wt.wait_duration_ms DESC;`;

app.get('/alertas/bloqueos', async (req, res) => {
  const min = Math.max(1, parseInt(req.query.min || '30', 10));
  const umbralMs = min * 60 * 1000;
  const nocache = req.query.nocache === '1';

  const cacheKey = `alertabloq::${min}`;
  if (!nocache) {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const t0 = Date.now();
  const results = await Promise.allSettled(INSTANCES.map(async (inst) => {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = QUERY_TIMEOUT_MS;
    reqQ.input('ms', sql.BigInt, umbralMs);
    const r = await reqQ.query(ALERTA_BLOQUEOS_SQL);
    const rows = r.recordset.map(row => ({
      instancia:       inst.name,
      baseDatos:       row.bd || '(desconocida)',
      minutos:         Math.floor((row.ms || 0) / 60000),
      bloqueadoSpid:   row.bloqueado_spid,
      bloqueadoLogin:  row.bloqueado_login,
      bloqueadorSpid:  row.bloqueador_spid,
      bloqueadorLogin: row.bloqueador_login,
    }));
    /* Resolver usuario de la app para los SPID involucrados */
    const umap = await resolverUsuariosApp(pool, inst.name, rows.flatMap(x=>[x.bloqueadorSpid, x.bloqueadoSpid]));
    if (Object.keys(umap).length) rows.forEach(x => {
      const b = umap[x.bloqueadorSpid]; if (b) x.bloqueadorUsuarioApp = b.usuario;
      const a = umap[x.bloqueadoSpid];  if (a) x.bloqueadoUsuarioApp  = a.usuario;
    });
    return rows;
  }));

  const items = [];
  const errors = [];
  results.forEach((r, i) => {
    if (r.status === 'fulfilled') items.push(...r.value);
    else errors.push({ instance: INSTANCES[i].name, error: r.reason?.message || String(r.reason) });
  });
  items.sort((a, b) => b.minutos - a.minutos);

  const payload = {
    umbralMin: min, items, total: items.length,
    instancias: [...new Set(items.map(x => x.instancia))],
    bases:      [...new Set(items.map(x => `${x.instancia}·${x.baseDatos}`))].length,
    errors, elapsedMs: Date.now() - t0, ts: new Date().toISOString(),
  };
  cacheSetTtl(cacheKey, payload, 30);   // TTL 30s
  if (items.length) log('info', `/alertas/bloqueos min=${min} -> ${items.length} bloqueos prolongados`);
  res.json({ ...payload, cached: false });
});

/* ── /jobs?instance=NAME : auditoría EN VIVO de los jobs del SQL Agent ───────
   Un registro por job: estado, último resultado, próxima ejecución, pasos y si
   está corriendo ahora. Requiere que audit_user sea miembro del rol de msdb
   SQLAgentReaderRole (o sysadmin) para ver TODOS los jobs, no solo los propios. */
/* Consulta principal: solo tablas que cubre SQLAgentReaderRole */
const JOBS_SQL = `
SET NOCOUNT ON;
;WITH lastrun AS (
  SELECT js.job_id, js.last_run_outcome, js.last_run_date, js.last_run_time, js.last_run_duration
  FROM msdb.dbo.sysjobservers js
),
nextrun AS (
  SELECT jsch.job_id,
         MIN(CASE WHEN jsch.next_run_date>0
                  THEN DATEADD(SECOND,
                        (jsch.next_run_time/10000)*3600 + (jsch.next_run_time/100%100)*60 + (jsch.next_run_time%100),
                        CONVERT(datetime, CONVERT(char(8), jsch.next_run_date))) END) AS next_run
  FROM msdb.dbo.sysjobschedules jsch
  GROUP BY jsch.job_id
),
steps AS (
  SELECT job_id, COUNT(*) AS n_steps FROM msdb.dbo.sysjobsteps GROUP BY job_id
)
SELECT
  CONVERT(varchar(36), j.job_id) AS job_id,
  j.name, j.enabled, j.description,
  SUSER_SNAME(j.owner_sid) AS owner,
  c.name AS category,
  lr.last_run_outcome,
  CASE WHEN lr.last_run_date>0
       THEN DATEADD(SECOND,
             (lr.last_run_time/10000)*3600 + (lr.last_run_time/100%100)*60 + (lr.last_run_time%100),
             CONVERT(datetime, CONVERT(char(8), lr.last_run_date))) END AS last_run,
  lr.last_run_duration,
  nr.next_run,
  ISNULL(st.n_steps,0) AS n_steps
FROM msdb.dbo.sysjobs j
LEFT JOIN msdb.dbo.syscategories c ON c.category_id = j.category_id
LEFT JOIN lastrun lr ON lr.job_id = j.job_id
LEFT JOIN nextrun nr ON nr.job_id = j.job_id
LEFT JOIN steps   st ON st.job_id = j.job_id
ORDER BY j.name;`;

/* Consulta aparte: jobs corriendo AHORA. Puede fallar por permisos sobre
   sysjobactivity; si falla, se omite la marca "corriendo" sin tumbar todo. */
const JOBS_RUNNING_SQL = `
SET NOCOUNT ON;
SELECT CONVERT(varchar(36), ja.job_id) AS job_id, MAX(ja.start_execution_date) AS started
FROM msdb.dbo.sysjobactivity ja
WHERE ja.start_execution_date IS NOT NULL
  AND ja.stop_execution_date IS NULL
  AND ja.session_id = (SELECT MAX(session_id) FROM msdb.dbo.sysjobactivity)
GROUP BY ja.job_id;`;

const OUTCOME_TXT = { 0:'Falló', 1:'Correcto', 2:'Reintento', 3:'Cancelado', 5:'Desconocido' };

function durHHMMSStoSec(d){
  d = parseInt(d||0,10);
  const h=Math.floor(d/10000), m=Math.floor(d/100)%100, s=d%100;
  return h*3600+m*60+s;
}

app.get('/jobs', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  if (!instName) return res.status(400).json({ error: 'Falta el parametro instance.' });
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });

  const cacheKey = `jobs::${instName}`;
  if (req.query.nocache !== '1') {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const started = Date.now();
  try {
    const pool = await getPool(inst);
    const reqQ = pool.request();
    reqQ.timeout = QUERY_TIMEOUT_MS;
    const r = await reqQ.query(JOBS_SQL);

    /* Intentar la marca de "corriendo"; si no hay permiso, se omite */
    const running = new Map();
    let runningOk = true;
    try {
      const rr = await pool.request().query(JOBS_RUNNING_SQL);
      rr.recordset.forEach(x => running.set((x.job_id||'').toLowerCase(), x.started));
    } catch (e2) {
      runningOk = false;
      log('warn', `/jobs ${instName}: sin permiso para 'corriendo' (sysjobactivity): ${e2.message}`);
    }

    const items = r.recordset.map(row => {
      const jid = (row.job_id||'').toLowerCase();
      const since = running.get(jid);
      return {
        nombre:        row.name,
        habilitado:    !!row.enabled,
        owner:         row.owner,
        categoria:     row.category,
        descripcion:   (row.description||'').trim().slice(0,400),
        ultimoResultado: row.last_run_outcome==null ? null : (OUTCOME_TXT[row.last_run_outcome]||String(row.last_run_outcome)),
        ultimoResultadoCod: row.last_run_outcome,
        ultimaEjecucion: row.last_run ? new Date(row.last_run).toISOString() : null,
        duracionSeg:   durHHMMSStoSec(row.last_run_duration),
        proximaEjecucion: row.next_run ? new Date(row.next_run).toISOString() : null,
        pasos:         row.n_steps,
        corriendo:     !!since,
        corriendoDesde: since ? new Date(since).toISOString() : null,
      };
    });

    const payload = {
      instance: instName, items, total: items.length,
      habilitados: items.filter(x=>x.habilitado).length,
      fallidos:    items.filter(x=>x.ultimoResultadoCod===0).length,
      corriendo:   items.filter(x=>x.corriendo).length,
      runningDisponible: runningOk,
      elapsedMs: Date.now() - started, ts: new Date().toISOString()
    };
    cacheSetTtl(cacheKey, payload, 5);
    log('info', `/jobs ${instName} -> ${items.length} jobs, ${payload.elapsedMs} ms`);
    res.json({ ...payload, cached: false });
  } catch (e) {
    log('error', `/jobs ${instName}: ${e.message}`);
    /* Mostrar el error real (qué objeto/permiso) para diagnosticar */
    res.status(500).json({ error: e.message });
  }
});

/* ════════════════════════════════════════════════════════════════════════
   /jobs/roadmap : genera el "roadmap" de jobs de TODAS las instancias
   - Extrae jobs, horarios, pasos (BD + objetos parseados del SQL) y duración
     promedio, y calcula las CONVERGENCIAS (jobs que se solapan en el tiempo y
     tocan la misma BD -> ámbar, o el mismo objeto/tabla -> rojo).
   - La pestaña Roadmap de la app consume este JSON (o uno guardado).
   ════════════════════════════════════════════════════════════════════════ */
const ROADMAP_JOBS_SQL = `
SET NOCOUNT ON;
SELECT CONVERT(varchar(36),j.job_id) AS job_id, j.name, j.enabled,
       SUSER_SNAME(j.owner_sid) AS owner,
       s.active_start_time, s.freq_type, s.freq_interval,
       s.freq_subday_type, s.freq_subday_interval,
       s.enabled AS sched_enabled
FROM msdb.dbo.sysjobs j
LEFT JOIN msdb.dbo.sysjobschedules jsch ON jsch.job_id = j.job_id
LEFT JOIN msdb.dbo.sysschedules s ON s.schedule_id = jsch.schedule_id
ORDER BY j.name;`;

const ROADMAP_STEPS_SQL = `
SET NOCOUNT ON;
SELECT CONVERT(varchar(36),job_id) AS job_id, step_id, step_name,
       database_name, command
FROM msdb.dbo.sysjobsteps ORDER BY job_id, step_id;`;

const ROADMAP_DUR_SQL = `
SET NOCOUNT ON;
SELECT CONVERT(varchar(36),job_id) AS job_id,
       AVG( (run_duration/10000)*3600 + (run_duration/100%100)*60 + (run_duration%100) ) AS avg_dur_sec
FROM msdb.dbo.sysjobhistory
WHERE step_id = 0
GROUP BY job_id;`;

/* Linked servers definidos en la instancia: nombre -> servidor real (data_source).
   Permite resolver una referencia de 4 partes [LINKED].bd.esq.obj al NODO real. */
const ROADMAP_SRV_SQL = `
SET NOCOUNT ON;
SELECT name, data_source, is_linked, server_id
FROM sys.servers;`;

/* Normaliza un nombre de servidor/data_source para comparar (quita puerto, TCP:,
   mayúsculas). hostOf() devuelve solo el host (antes del \\instancia).           */
function normSrv(s){ return (s||'').toString().trim().toUpperCase()
  .replace(/^TCP:/,'').split(',')[0].split(';')[0].trim(); }
function hostOf(s){ return normSrv(s).split('\\')[0].trim(); }

/* Ejecuciones REALES de una fecha (run_date entero YYYYMMDD) */
const ROADMAP_HIST_SQL = `
SET NOCOUNT ON;
SELECT CONVERT(varchar(36),job_id) AS job_id, run_time, run_duration
FROM msdb.dbo.sysjobhistory
WHERE step_id = 0 AND run_date = @fecha;`;

/* ¿Es un objeto de catálogo/sistema? (per-instancia, no cuenta como convergencia) */
function esObjetoSistema(o){
  return /^(sys|information_schema)\./.test(o)
      || /\.(sysjobs|sysjobhistory|sysjobschedules|sysschedules|sysjobactivity|sysjobsteps|syscategories|sysjobservers|sysssislog|syssessions)$/.test(o)
      || /\.sysdiagrams$/.test(o);
}

/* Parsear objetos del T-SQL de un paso. Devuelve:
   - local : objetos accedidos localmente (esquema.tabla), de nombres de 2-3 partes
   - remoto: objetos accedidos vía LINKED SERVER (nombres de 4 partes
             [servidor].bd.esquema.tabla) -> esquema.tabla
   La distinción es clave: dos objetos locales con el mismo nombre en instancias
   distintas NO son el mismo objeto; solo un acceso remoto (4 partes) es un
   cruce real entre instancias.                                                */
function parseObjetos(cmd){
  const local = new Set(), remoto = new Set(), escrituras = new Set();
  const remotoRefs = [];   // {server, nombre} del acceso de 4 partes (linked server)
  if(!cmd) return { local:[], remoto:[], escrituras:[], remotoRefs:[] };
  /* Captura la operación + el objeto. Operaciones de ESCRITURA generan bloqueo. */
  const re = /\b(FROM|JOIN|UPDATE|INSERT\s+INTO|INSERT|INTO|DELETE\s+FROM|DELETE|MERGE(?:\s+INTO)?|TRUNCATE\s+TABLE)\s+(\[?[A-Za-z0-9_#$]+\]?(?:\.\[?[A-Za-z0-9_#$]*\]?){0,3})/gi;
  const esEscritura = op => /UPDATE|INSERT|INTO|DELETE|MERGE|TRUNCATE/i.test(op);
  let m;
  while((m = re.exec(cmd)) !== null){
    const op = m[1];
    let obj = m[2].replace(/[\[\]]/g,'').toLowerCase();
    if(obj.startsWith('#')) continue;                 // temporales
    const parts = obj.split('.').filter(Boolean);
    const nombre = parts.slice(-2).join('.');
    if(parts.length >= 4){                              // [srv].bd.esq.tabla -> remoto
      remoto.add(nombre);
      remotoRefs.push({ server: parts[0], nombre });    // conserva el linked server
    }
    else if(parts.length >= 2){
      local.add(nombre);
      if(esEscritura(op)) escrituras.add(nombre);      // objeto local escrito
    }
    if(local.size + remoto.size > 60) break;
  }
  return { local:[...local], remoto:[...remoto], escrituras:[...escrituras], remotoRefs };
}

function hhmmssToSec(t){ t=parseInt(t||0,10); return Math.floor(t/10000)*3600 + Math.floor(t/100)%100*60 + t%100; }

/* Piso de ventana (min): estabiliza la proyección para que no dependa del
   ruido de la duración medida en el historial. Ajustable por .env. */
const ROADMAP_MIN_VENTANA = Math.max(1, parseInt(process.env.ROADMAP_MIN_VENTANA_MIN || '5', 10));

/* Minutos del día (0..1439) y ventanas de ejecución, según los horarios */
function jobMinutos(scheds, durSec){
  const mins = new Set();
  const windows = [];
  const durMin = Math.max(ROADMAP_MIN_VENTANA, Math.ceil((durSec||60)/60));
  let totalStarts = 0;
  for(const sc of scheds){
    if(sc.active_start_time==null) continue;
    const startMin = Math.floor(hhmmssToSec(sc.active_start_time)/60);
    const st = sc.freq_subday_type, iv = sc.freq_subday_interval||0;
    let starts=[];
    if(st===4 && iv>0){ for(let x=startMin;x<1440;x+=iv) starts.push(x); }
    else if(st===8 && iv>0){ for(let x=startMin;x<1440;x+=iv*60) starts.push(x); }
    else if(st===2 && iv>0){ const s=Math.max(1,Math.round(iv/60)); for(let x=startMin;x<1440;x+=s) starts.push(x); }
    else starts.push(startMin);
    totalStarts += starts.length;
    for(const s0 of starts){
      windows.push({ ini:s0, fin:Math.min(1439, s0+durMin) });
      for(let k=0;k<durMin;k++){ const mm=s0+k; if(mm>=0&&mm<1440) mins.add(mm); }
    }
  }
  return { mins, frecuente: totalStarts > 48, windows };   // >48 arranques/día = monitor frecuente
}

app.get('/jobs/roadmap', async (req, res) => {
  const incFrec = req.query.frecuentes === '1';
  const modo = req.query.modo === 'real' ? 'real' : 'programado';
  /* fecha YYYY-MM-DD -> entero YYYYMMDD (hoy por defecto, hora local del server) */
  let fechaInt = 0, fechaStr = req.query.fecha || '';
  if (modo === 'real') {
    const d = fechaStr ? new Date(fechaStr + 'T00:00:00') : new Date();
    fechaInt = d.getFullYear()*10000 + (d.getMonth()+1)*100 + d.getDate();
    fechaStr = `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,'0')}-${String(d.getDate()).padStart(2,'0')}`;
  }
  const cacheKey = `roadmap::${modo}::${fechaInt}::${incFrec}`;
  if (req.query.nocache !== '1') {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }

  const started = Date.now();
  const errors = [];
  const jobs = [];   // {instancia,nombre,habilitado,owner,dbs:[],objetos:[],frecuente,scheds:[],durSec,minArr:[]}
  const linkedSrvByInst = new Map();   // instancia -> [{name,dataSource}] de sus linked servers

  await Promise.all(INSTANCES.map(async inst => {
    try {
      const pool = await getPool(inst);
      const [rJobs, rSteps, rDur, rSrv] = await Promise.all([
        pool.request().query(ROADMAP_JOBS_SQL),
        pool.request().query(ROADMAP_STEPS_SQL),
        pool.request().query(ROADMAP_DUR_SQL).catch(()=>({recordset:[]})),
        pool.request().query(ROADMAP_SRV_SQL).catch(()=>({recordset:[]})),
      ]);
      const dur = new Map(rDur.recordset.map(x=>[x.job_id.toLowerCase(), x.avg_dur_sec]));
      /* linked servers de ESTA instancia: nombre(lower) -> data_source */
      linkedSrvByInst.set(inst.name, (rSrv.recordset||[]).filter(s=>s.is_linked)
        .map(s=>({ name:(s.name||'').toString(), dataSource:(s.data_source||'').toString() })));

      /* Modo REAL: ventanas de las ejecuciones reales de la fecha */
      const histByJob = new Map();
      if (modo === 'real') {
        const rq = pool.request(); rq.timeout = QUERY_TIMEOUT_MS;
        rq.input('fecha', sql.Int, fechaInt);
        const rh = await rq.query(ROADMAP_HIST_SQL);
        rh.recordset.forEach(h => {
          const k = h.job_id.toLowerCase();
          const rt = h.run_time|0, rd = h.run_duration|0;
          const startMin = Math.floor(((Math.floor(rt/10000)*3600 + Math.floor(rt/100)%100*60 + rt%100))/60);
          const durSec = Math.floor(rd/10000)*3600 + Math.floor(rd/100)%100*60 + rd%100;
          const durMin = Math.max(1, Math.ceil(durSec/60));
          const ini = Math.max(0, Math.min(1439, startMin));
          const fin = Math.min(1440, ini + durMin);
          if(!histByJob.has(k)) histByJob.set(k, []);
          histByJob.get(k).push({ ini, fin });
        });
      }
      const steps = new Map();
      rSteps.recordset.forEach(s=>{
        const k=s.job_id.toLowerCase();
        if(!steps.has(k)) steps.set(k,{dbs:new Set(),objetos:new Set(),remotos:new Set(),escrituras:new Set(),remotosRef:[]});
        const e=steps.get(k);
        if(s.database_name) e.dbs.add(s.database_name.toLowerCase());
        const po = parseObjetos(s.command);
        po.local.forEach(o=>{ if(!esObjetoSistema(o)) e.objetos.add(o); });   // locales no-sistema
        po.remoto.forEach(o=>{ if(!esObjetoSistema(o)) e.remotos.add(o); });  // accesos por linked server
        po.escrituras.forEach(o=>{ if(!esObjetoSistema(o)) e.escrituras.add(o); });  // objetos escritos
        (po.remotoRefs||[]).forEach(rr=>{ if(!esObjetoSistema(rr.nombre)) e.remotosRef.push(rr); });  // {server,nombre}
      });
      // agrupar horarios por job
      const schedByJob = new Map();
      const meta = new Map();
      rJobs.recordset.forEach(r=>{
        const k=r.job_id.toLowerCase();
        if(!meta.has(k)) meta.set(k,{nombre:r.name,enabled:!!r.enabled,owner:r.owner});
        if(r.active_start_time!=null && r.sched_enabled!==0){
          if(!schedByJob.has(k)) schedByJob.set(k,[]);
          schedByJob.get(k).push(r);
        }
      });
      for(const [k,mt] of meta){
        const scheds = schedByJob.get(k)||[];
        const stp = steps.get(k)||{dbs:new Set(),objetos:new Set(),remotos:new Set(),escrituras:new Set(),remotosRef:[]};
        const durSec = Math.round(dur.get(k)||60);
        let windows, mins, frecuente;
        if (modo === 'real') {
          windows = (histByJob.get(k)||[]).sort((a,b)=>a.ini-b.ini);
          const ms = new Set(); windows.forEach(w=>{ for(let m=w.ini;m<w.fin&&m<1440;m++) ms.add(m); });
          mins = [...ms]; frecuente = windows.length > 48;
        } else {
          const r = jobMinutos(scheds, durSec);
          windows = r.windows; mins = [...r.mins]; frecuente = r.frecuente;
        }
        jobs.push({
          instancia: inst.name, nombre: mt.nombre, habilitado: mt.enabled, owner: mt.owner,
          dbs:[...stp.dbs], objetos:[...stp.objetos], remotos:[...stp.remotos], escrituras:[...stp.escrituras], remotosRef: stp.remotosRef||[], durSec, frecuente,
          programado: scheds.length>0,
          ejecutado: windows.length>0,
          minArr: mins.sort((a,b)=>a-b),
          windows,
        });
      }
    } catch(e){ errors.push({ instance: inst.name, error: e.message }); }
  }));

  /* ── Calcular convergencias ─────────────────────────────────────────── */
  const activos = jobs.filter(j => (incFrec || !j.frecuente) && j.minArr.length
      && (modo==='real' ? j.ejecutado : (j.habilitado && j.programado)));
  const minuteMap = Array.from({length:1440}, ()=>[]);
  activos.forEach((j,idx)=> j.minArr.forEach(m=> minuteMap[m].push(idx)));
  const inter = (a,b)=>{ const s=new Set(a); return b.filter(x=>s.has(x)); };
  /* BD de sistema: no cuentan como convergencia (casi todo job corre en master
     como contexto, no porque de verdad compartan esa BD).                     */
  const SYS_DBS = new Set(['master','msdb','tempdb','model','distribution','ssisdb']);
  const noSys = arr => arr.filter(x => !SYS_DBS.has(x) && !x.startsWith('sys.'));
  const pares = new Map();
  for(let m=0;m<1440;m++){
    const list = minuteMap[m];
    if(list.length<2 || list.length>150) continue;
    for(let a=0;a<list.length;a++) for(let b=a+1;b<list.length;b++){
      const i=list[a], k=list[b];
      const key = i<k ? i+'_'+k : k+'_'+i;
      if(pares.has(key)){ pares.get(key).mins.push(m); continue; }
      const A=activos[i], B=activos[k];
      const misma = A.instancia===B.instancia;
      let objShared, dbShared;
      if(misma){
        /* Misma instancia: objetos y BD locales que de verdad comparten */
        objShared = noSys(inter(A.objetos,B.objetos));
        dbShared  = noSys(inter(A.dbs,B.dbs));
      } else {
        /* Entre instancias: SOLO cuenta si uno accede al objeto del otro por
           linked server (referencia de 4 partes). Objetos locales con el mismo
           nombre en instancias distintas son copias independientes -> no cuentan. */
        objShared = noSys([...new Set([
          ...inter(A.remotos||[], B.objetos),
          ...inter(B.remotos||[], A.objetos),
        ])]);
        dbShared = [];   // la convergencia de BD entre instancias no aplica
      }
      if(objShared.length || dbShared.length){
        /* ¿Genera bloqueo? Sólo si tocan el MISMO objeto a la vez y al menos
           uno lo ESCRIBE. Dos lecturas del mismo objeto no se bloquean. */
        let bloqueo = 'no';
        if(objShared.length){
          const escA = objShared.filter(o => (A.escrituras||[]).includes(o));
          const escB = objShared.filter(o => (B.escrituras||[]).includes(o));
          if(escA.length && escB.length) bloqueo = 'alto';        // ambos escriben
          else if(escA.length || escB.length) bloqueo = 'medio';  // uno escribe, otro lee
          else bloqueo = 'bajo';                                   // ambos leen
        } else {
          bloqueo = 'posible';   // misma BD sin objeto común identificado
        }
        pares.set(key,{
          a:{instancia:A.instancia,nombre:A.nombre}, b:{instancia:B.instancia,nombre:B.nombre},
          tipo: objShared.length?'objeto':'bd',
          objetos: objShared, bds: dbShared,
          mismaInstancia: misma, bloqueo,
          mins:[m],
        });
      }
    }
  }
  let cruces = [...pares.values()].map(p=>({
    a:p.a, b:p.b, tipo:p.tipo, objetos:p.objetos, bds:p.bds, bloqueo:p.bloqueo,
    mismaInstancia:p.mismaInstancia, mins:p.mins.slice().sort((x,y)=>x-y),
    desdeMin: Math.min(...p.mins),
  }));
  const ordenBloqueo = { alto:0, medio:1, bajo:2, posible:3, no:4 };

  /* ── Relaciones por LINKED SERVER (estructurales, SIN depender del tiempo) ──
     Un job accede por linked server (nombre de 4 partes [LS].bd.esq.obj) a OTRO
     NODO. El destino se resuelve con sys.servers: el linked server [LS] -> su
     data_source -> la instancia real a la que apunta. Así aparecen TODOS los
     nodos destino reales, no solo los que casualmente tienen el mismo objeto.  */
  const minsSolape = (a,b)=>{ const s=new Set(a); let n=0; for(const m of b) if(s.has(m)) n++; return n; };
  /* Resolver linked server (en instancia origInst) -> nombre de instancia nuestra */
  const resolverLS = (origInst, lsName) => {
    const defs = linkedSrvByInst.get(origInst) || [];
    const def = defs.find(d => d.name.toLowerCase() === (lsName||'').toLowerCase());
    const ds = def ? def.dataSource : '';
    /* 1) data_source == server de alguna instancia */
    if(ds){
      let hit = INSTANCES.find(i => normSrv(i.server) === normSrv(ds));
      if(!hit) hit = INSTANCES.find(i => hostOf(i.server) === hostOf(ds) && hostOf(ds));
      if(hit) return { instancia: hit.name, dataSource: ds, ls: def.name };
    }
    /* 2) el nombre del linked server coincide con una instancia nuestra */
    let byName = INSTANCES.find(i => i.name.toLowerCase() === (lsName||'').toLowerCase()
                                  || normSrv(i.server) === normSrv(lsName));
    if(byName) return { instancia: byName.name, dataSource: ds||lsName, ls: lsName };
    /* 3) no resuelto: se muestra el nombre crudo del linked server */
    return { instancia: null, dataSource: ds||'', ls: lsName };
  };
  /* Índice de jobs por instancia para buscar el job dueño del objeto en destino */
  const jobsByInst = new Map();
  jobs.forEach(j=>{ if(!jobsByInst.has(j.instancia)) jobsByInst.set(j.instancia,[]); jobsByInst.get(j.instancia).push(j); });

  const linkedMap = new Map();
  jobs.forEach(A=>{
    (A.remotosRef||[]).forEach(rr=>{
      const nombre = rr.nombre;
      if(esObjetoSistema(nombre)) return;
      const tgt = resolverLS(A.instancia, rr.server);
      if(tgt.instancia === A.instancia) return;   // no es cruce entre nodos
      const destInst = tgt.instancia;             // puede ser null (sin resolver)
      const key = A.instancia+'|'+A.nombre+'||'+(destInst||tgt.ls)+'|'+nombre;
      /* job(s) dueños del objeto en el nodo destino (si lo conocemos) */
      let destJobs = [], solape = 0, escrito = false;
      if(destInst){
        destJobs = (jobsByInst.get(destInst)||[]).filter(b => (b.objetos||[]).includes(nombre));
        destJobs.forEach(b=>{ const s=minsSolape(A.minArr,b.minArr); if(s>solape) solape=s;
          if((b.escrituras||[]).includes(nombre)) escrito=true; });
        if((A.escrituras||[]).includes(nombre)) escrito=true;
      }
      let bloqueo = 'no';
      if(solape>0) bloqueo = escrito ? 'alto' : 'bajo';
      const prev = linkedMap.get(key);
      if(prev){ if(!prev.objetos.includes(nombre)) prev.objetos.push(nombre);
                prev.destJobs = [...new Set([...prev.destJobs, ...destJobs.map(b=>b.nombre)])];
                if(solape>prev.solapeMin){ prev.solapeMin=solape; prev.solapoHoy=solape>0; prev.bloqueo=bloqueo; }
                return; }
      linkedMap.set(key,{
        origen:{instancia:A.instancia,nombre:A.nombre},
        destino:{instancia:destInst, linkedServer:tgt.ls, dataSource:tgt.dataSource},
        destJobs: destJobs.map(b=>b.nombre),
        objetos: [nombre], escribe: escrito,
        resuelto: !!destInst, solapoHoy: solape>0, solapeMin: solape, bloqueo,
      });
    });
  });
  const linked = [...linkedMap.values()]
    .sort((x,y)=> (Number(y.resuelto)-Number(x.resuelto)) || (y.solapeMin - x.solapeMin)
               || x.origen.instancia.localeCompare(y.origen.instancia));
  /* Arcos nodo->nodo (únicos) para dibujar flechas en el diagrama */
  const linkedEdgesMap = new Map();
  linked.forEach(l=>{ if(!l.destino.instancia) return;
    const key=l.origen.instancia+'>'+l.destino.instancia;
    const e=linkedEdgesMap.get(key)||{a:l.origen.instancia,b:l.destino.instancia,rel:0,solapan:0};
    e.rel++; if(l.solapoHoy) e.solapan++; linkedEdgesMap.set(key,e); });
  const linkedEdges = [...linkedEdgesMap.values()];

  /* ── Sembrar CRUCES entre instancias desde las relaciones linked resueltas ──
     Para cada relación A --(linked server)--> nodo destino, por cada job del
     destino que toca LOCALMENTE ese objeto, si sus ventanas se solapan en el
     tiempo generamos una convergencia entre instancias (tipo objeto). Así el
     "linked server toca un objeto de otra instancia" aparece como cruce en el
     panel del momento, en Cruces, en la línea de tiempo y en el diagrama,
     junto a los cruces locales de esos mismos objetos.                        */
  const jobByKey = new Map();
  jobs.forEach(j=> jobByKey.set(j.instancia+'|'+j.nombre, j));
  const minsComunes = (a,b)=>{ const s=new Set(a); const r=[]; for(const m of b) if(s.has(m)) r.push(m); return r; };
  const crucesKey = new Set(cruces.map(c=>{
    const k1=c.a.instancia+'|'+c.a.nombre, k2=c.b.instancia+'|'+c.b.nombre; return k1<k2?k1+'||'+k2:k2+'||'+k1; }));
  linked.forEach(l=>{
    if(!l.destino.instancia) return;
    const A = jobByKey.get(l.origen.instancia+'|'+l.origen.nombre); if(!A) return;
    (l.destJobs||[]).forEach(bn=>{
      const B = jobByKey.get(l.destino.instancia+'|'+bn); if(!B) return;
      const comunes = minsComunes(A.minArr, B.minArr);
      if(!comunes.length) return;                         // sólo si coinciden en el tiempo
      const k1=A.instancia+'|'+A.nombre, k2=B.instancia+'|'+B.nombre;
      const key = k1<k2?k1+'||'+k2:k2+'||'+k1;
      if(crucesKey.has(key)) return;                      // ya existe ese par
      crucesKey.add(key);
      const objs = l.objetos||[];
      const escA = objs.some(o=>(A.escrituras||[]).includes(o));
      const escB = objs.some(o=>(B.escrituras||[]).includes(o));
      const bloqueo = (escA&&escB)?'alto':(escA||escB)?'medio':'bajo';
      cruces.push({
        a:{instancia:A.instancia,nombre:A.nombre}, b:{instancia:B.instancia,nombre:B.nombre},
        tipo:'objeto', objetos:objs, bds:[], bloqueo, mismaInstancia:false,
        viaLinkedServer:true, linkedServer:l.destino.linkedServer||null,
        mins:comunes.slice().sort((x,y)=>x-y), desdeMin:Math.min(...comunes),
      });
    });
  });

  /* convergencias (resumen ordenado) a partir de TODOS los cruces (incl. linked) */
  const convergencias = cruces.map(p=>({
    a:p.a, b:p.b, tipo:p.tipo, objetos:p.objetos, bds:p.bds, bloqueo:p.bloqueo,
    mismaInstancia:p.mismaInstancia, viaLinkedServer:p.viaLinkedServer||false,
    desdeMin:p.desdeMin, minutos:p.mins.length,
  })).sort((x,y)=> (ordenBloqueo[x.bloqueo]-ordenBloqueo[y.bloqueo]) || (x.desdeMin-y.desdeMin));

  /* Ejecuciones del día (ventanas) para la reproducción */
  const ejecuciones = [];
  activos.forEach(j => j.windows.forEach(w =>
    ejecuciones.push({ inst:j.instancia, nombre:j.nombre, ini:w.ini, fin:w.fin })));

  const payload = {
    generado: new Date().toISOString(),
    modo, fecha: fechaStr || null,
    instancias: [...new Set(jobs.map(j=>j.instancia))],
    totalJobs: jobs.length,
    jobsProgramados: modo==='real'
      ? jobs.filter(j=>j.ejecutado).length
      : jobs.filter(j=>j.programado && j.habilitado).length,
    frecuentesIncluidos: incFrec,
    convObjeto: convergencias.filter(c=>c.tipo==='objeto').length,
    convBd: convergencias.filter(c=>c.tipo==='bd').length,
    convBloquean: convergencias.filter(c=>c.bloqueo==='alto'||c.bloqueo==='medio').length,
    totalEjecuciones: ejecuciones.length,
    totalCruces: cruces.length,
    linkedTotal: linked.length,
    linkedResueltos: linked.filter(l=>l.resuelto).length,
    linkedSolapan: linked.filter(l=>l.solapoHoy).length,
    convergencias, cruces, ejecuciones, linked, linkedEdges,
    jobs: jobs.map(j=>({ instancia:j.instancia, nombre:j.nombre, habilitado:j.habilitado,
      programado:j.programado, frecuente:j.frecuente, dbs:j.dbs, objetos:j.objetos,
      remotos:j.remotos, escrituras:j.escrituras, durSec:j.durSec, minArr:j.minArr, windows:j.windows })),
    errors, elapsedMs: Date.now()-started,
  };
  cacheSetTtl(cacheKey, payload, 120);
  log('info', `/jobs/roadmap -> ${jobs.length} jobs, ${convergencias.length} convergencias, ${payload.elapsedMs} ms`);
  res.json({ ...payload, cached:false });
});

/* ── /permisos/historico?instance=NAME : deriva de permisos (qué cambió) ────
   Lee AdmonDB.dbo.sp_PermisosCambios (lo instala hist_permisos.sql).       */
app.get('/permisos/historico', async (req, res) => {
  const instName = (req.query.instance || '').toString();
  if (!instName) return res.status(400).json({ error: 'Falta el parametro instance.' });
  const inst = INSTANCES.find(i => i.name === instName);
  if (!inst) return res.status(404).json({ error: `Instancia '${instName}' no encontrada.` });
  try {
    const pool = await getPool(inst);
    const q = pool.request(); q.timeout = QUERY_TIMEOUT_MS;
    const r = await q.query('EXEC AdmonDB.dbo.sp_PermisosCambios;');
    const items = (r.recordset || []).map(x => ({
      accion: x.accion, ambito: x.ambito, baseDatos: x.baseDatos,
      principal: x.principal, clase: x.clase, detalle: x.detalle,
    }));
    res.json({ instance: instName, items, total: items.length,
      nuevos: items.filter(i=>i.accion==='NUEVO').length,
      removidos: items.filter(i=>i.accion==='REMOVIDO').length,
      ts: new Date().toISOString() });
  } catch (e) {
    let msg = e.message;
    if (/sp_PermisosCambios|Invalid object/i.test(e.message))
      msg = 'Falta instalar hist_permisos.sql en este nodo (AdmonDB.dbo.sp_PermisosCambios).';
    res.status(500).json({ error: msg });
  }
});

/* ── /dashboard/estado : semáforo de salud de TODAS las instancias ──────────
   Por nodo: bloqueos activos, jobs fallidos hoy, backups críticos (sin full
   reciente) y sesiones activas. Pensado para la pestaña Inicio.            */
const ESTADO_SQL = `
SET NOCOUNT ON;
SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;
DECLARE @bloqueos int = (SELECT COUNT(*) FROM sys.dm_os_waiting_tasks
    WHERE blocking_session_id > 0 AND blocking_session_id <> session_id);
DECLARE @sesAct int = (SELECT COUNT(*) FROM sys.dm_exec_sessions
    WHERE is_user_process = 1 AND status = 'running');
DECLARE @jobsFail int = 0, @bkCrit int = 0;
BEGIN TRY
  SET @jobsFail = (SELECT COUNT(DISTINCT h.job_id) FROM msdb.dbo.sysjobhistory h
    WHERE h.step_id = 0 AND h.run_status = 0
      AND CONVERT(datetime, CONVERT(char(8), h.run_date)) >= CAST(CAST(GETDATE() AS date) AS datetime));
END TRY BEGIN CATCH SET @jobsFail = -1; END CATCH
BEGIN TRY
  SET @bkCrit = (SELECT COUNT(*) FROM sys.databases d
    WHERE d.database_id > 4 AND d.state_desc = 'ONLINE' AND d.is_read_only = 0 AND d.source_database_id IS NULL
      AND d.name <> N'ReportServerTempDB'
      AND NOT EXISTS (SELECT 1 FROM msdb.dbo.backupset b
                      WHERE b.database_name COLLATE DATABASE_DEFAULT = d.name COLLATE DATABASE_DEFAULT
                        AND b.type = 'D'
                        AND b.backup_finish_date >= DATEADD(hour, -26, GETDATE())));
END TRY BEGIN CATCH SET @bkCrit = -1; END CATCH
SELECT @bloqueos AS bloqueos, @jobsFail AS jobsFallidos, @bkCrit AS backupsCriticos, @sesAct AS sesionesActivas;`;

app.get('/dashboard/estado', async (req, res) => {
  const cacheKey = 'estado::all';
  if (req.query.nocache !== '1') {
    const hit = cacheGet(cacheKey);
    if (hit) return res.json({ ...hit.data, cached: true, cachedAgeMs: Date.now() - hit.ts });
  }
  const started = Date.now();
  const results = await Promise.allSettled(INSTANCES.map(async inst => {
    const pool = await getPool(inst);
    const q = pool.request(); q.timeout = QUERY_TIMEOUT_MS;
    const r = await q.query(ESTADO_SQL);
    const row = r.recordset[0] || {};
    return {
      instancia: inst.name, server: inst.server,
      bloqueos: row.bloqueos|0, jobsFallidos: row.jobsFallidos, backupsCriticos: row.backupsCriticos,
      sesionesActivas: row.sesionesActivas|0, ok: true,
    };
  }));
  const nodos = results.map((r,i)=> r.status==='fulfilled' ? r.value
    : { instancia: INSTANCES[i].name, server: INSTANCES[i].server, ok:false, error: r.reason?.message||String(r.reason) });

  const sum = (f)=> nodos.reduce((a,n)=> a + (n.ok && n[f]>0 ? n[f] : 0), 0);
  const payload = {
    ts: new Date().toISOString(), elapsedMs: Date.now()-started,
    nodos,
    totales: {
      instancias: nodos.length,
      conectados: nodos.filter(n=>n.ok).length,
      bloqueos: sum('bloqueos'),
      jobsFallidos: sum('jobsFallidos'),
      backupsCriticos: sum('backupsCriticos'),
      caidos: nodos.filter(n=>!n.ok).length,
    },
  };
  cacheSetTtl(cacheKey, payload, 20);
  res.json({ ...payload, cached:false });
});

/* ── Manejador global de errores ─────────────────────────────────────────── */
app.use((err, _req, res, _next) => {
  log('error', 'unhandled:', err.message);
  res.status(500).json({ error: err.message });
});

/* ── Arranque ────────────────────────────────────────────────────────────── */
const server = app.listen(PORT, () => {
  console.log('\n================================================');
  console.log('  SQL Permissions Manager - API Backend v2');
  console.log('================================================');
  console.log(`  URL    : http://localhost:${PORT}`);
  console.log(`  Rutas  : /health  /instances  /permisos  /metrics`);
  console.log(`           /cache (DELETE)  /ping`);
  console.log(`  Cache  : TTL ${CACHE_TTL_MS/1000}s   Concurrencia BD: ${DB_CONCURRENCY}`);
  console.log(`  Inst.  : ${INSTANCES.length}`);
  INSTANCES.forEach(i => console.log(`    * ${i.name}  ->  ${i.server}:${i.port || 1433}`));
  console.log('================================================\n');

  if (WARMUP_ON_START && INSTANCES.length) {
    log('info', 'precalentando pools...');
    Promise.allSettled(INSTANCES.map(i =>
      getPool(i).catch(e => log('warn', `warmup ${i.name}: ${e.message}`))
    )).then(() => log('info', 'warmup terminado'));
  }
});

/* ── Graceful shutdown ───────────────────────────────────────────────────── */
let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  log('info', `recibido ${signal}, cerrando...`);
  server.close(() => log('info', 'http server cerrado'));
  await closeAllPools();
  setTimeout(() => process.exit(0), 500).unref();
}
process.on('SIGINT',  () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('unhandledRejection', e => log('error', 'unhandledRejection:', e?.message || e));
process.on('uncaughtException',  e => log('error', 'uncaughtException:', e?.message || e));