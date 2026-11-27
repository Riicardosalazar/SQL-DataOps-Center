/**
 * Queries SQL para la auditoría de permisos.
 *
 * BUG CORREGIDO respecto a v1:
 *   En la versión original, PERMISOS_SQL contenía un UNION ALL que mezclaba
 *   usuarios-de-BD con logins-de-servidor. Al ejecutarse con `USE [db]` en cada
 *   BD, los logins de servidor se duplicaban N veces (una por BD).
 *   Aquí se separan en dos queries:
 *     - QUERY_SERVER_LOGINS: corre UNA sola vez por instancia.
 *     - QUERY_DB_USERS:      corre una vez por BD (incluida master).
 */

/* ── 1) Logins de servidor — corre 1 vez por instancia ────────────────────── */
const QUERY_SERVER_LOGINS = `
DECLARE @inst NVARCHAR(256) = @@SERVERNAME;
DECLARE @ip   NVARCHAR(50)  = (
  SELECT TOP 1 local_net_address FROM sys.dm_exec_connections
  WHERE local_net_address IS NOT NULL
);

SELECT
  CASE WHEN sp.is_disabled = 1 THEN 'Inactivo' ELSE 'Activo' END     AS estado,
  CASE sp.type
    WHEN 'S' THEN 'SQL Login'     WHEN 'U' THEN 'Windows User'
    WHEN 'G' THEN 'Windows Group' ELSE sp.type_desc
  END                                                                 AS tipoUsuario,
  sp.name                                                             AS usuario,
  @inst                                                               AS instancia,
  ISNULL(@ip, 'N/A')                                                  AS ip,
  'master (nivel servidor)'                                           AS baseDatos,
  ISNULL(srv_role.name, 'Sin rol servidor')                           AS rolBD,
  ISNULL(srv_perm.permission_name, 'MEMBER (rol heredado)')           AS tipoPermiso,
  CASE srv_perm.state
    WHEN 'G' THEN 'GRANTED' WHEN 'D' THEN 'DENIED'
    WHEN 'R' THEN 'REVOKED' WHEN 'W' THEN 'GRANTED WITH GRANT'
    ELSE 'GRANTED'
  END                                                                 AS estadoPermiso,
  CASE
    WHEN srv_role.name IN ('sysadmin','securityadmin','serveradmin','setupadmin')
      OR srv_perm.permission_name IN ('CONTROL SERVER','ALTER ANY LOGIN','ALTER ANY DATABASE')
      THEN 'Alto'
    WHEN srv_role.name IN ('processadmin','diskadmin','dbcreator','bulkadmin')
      OR srv_perm.permission_name IN ('CREATE ANY DATABASE','ALTER SERVER STATE')
      THEN 'Medio'
    ELSE 'Bajo'
  END                                                                 AS riesgo,
  CONVERT(NVARCHAR(19),
    ISNULL(
      (SELECT MAX(login_time) FROM sys.dm_exec_sessions WHERE login_name = sp.name),
      sp.modify_date
    ), 120)                                                           AS ultimaConexion,
  ISNULL(sp.default_database_name, 'master')                          AS perfil,
  CONVERT(NVARCHAR(19), sp.create_date, 120)                          AS fechaCreacion,
  ''                                                                   AS justificacion,
  ''                                                                   AS responsable
FROM sys.server_principals sp
LEFT JOIN sys.server_role_members srm ON sp.principal_id = srm.member_principal_id
LEFT JOIN sys.server_principals srv_role
  ON srm.role_principal_id = srv_role.principal_id AND srv_role.type = 'R'
LEFT JOIN sys.server_permissions srv_perm
  ON srv_perm.grantee_principal_id = sp.principal_id AND srv_perm.class = 100
WHERE sp.type IN ('S','U','G')
  AND sp.name NOT LIKE '##%'
  AND sp.name NOT IN ('sa','NT AUTHORITY\\SYSTEM','NT SERVICE\\SQLSERVERAGENT')
  AND (srv_role.name IS NOT NULL OR srv_perm.permission_name IS NOT NULL);
`;

/* ── 2) Usuarios de BD — corre 1 vez por BD (con USE [db] antes) ──────────── */
const QUERY_DB_USERS = `
DECLARE @inst NVARCHAR(256) = @@SERVERNAME;
DECLARE @ip   NVARCHAR(50)  = (
  SELECT TOP 1 local_net_address FROM sys.dm_exec_connections
  WHERE local_net_address IS NOT NULL
);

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

  /* Huérfano: usuario de BD que apunta a SID sin login en server_principals */
  CASE
    WHEN dp.type IN ('S','U','G') AND sp.sid IS NULL THEN 'Si'
    ELSE 'No'
  END AS huerfano,

  CONVERT(
    NVARCHAR(19),
    ISNULL(
      (SELECT MAX(login_time) FROM sys.dm_exec_sessions WHERE login_name = COALESCE(sp.name, dp.name)),
      sp.modify_date
    ),
    120
  ) AS ultimaConexion,

  ISNULL(dp.default_schema_name, 'dbo')             AS perfil,
  CONVERT(NVARCHAR(19), dp.create_date, 120)        AS fechaCreacion,
  ''                                                 AS justificacion,
  ''                                                 AS responsable
FROM sys.database_principals dp
LEFT JOIN sys.server_principals     sp    ON dp.sid = sp.sid AND sp.type IN ('S','U','G')
LEFT JOIN sys.database_role_members drm   ON dp.principal_id = drm.member_principal_id
LEFT JOIN sys.database_principals   drole ON drm.role_principal_id = drole.principal_id
LEFT JOIN sys.database_permissions  perm
  ON (perm.grantee_principal_id = dp.principal_id
   OR perm.grantee_principal_id = drole.principal_id)
  AND perm.class = 0
WHERE dp.type NOT IN ('R')
  AND dp.name NOT IN ('dbo','guest','INFORMATION_SCHEMA','sys',
                      '##MS_PolicyEventProcessingLogin##','##MS_PolicyTsqlExecutionLogin##')
  AND dp.is_fixed_role = 0
  AND (drole.name IS NOT NULL OR perm.permission_name IS NOT NULL);
`;

/* ── 3) Lista de BDs de usuario ───────────────────────────────────────────── */
const QUERY_USER_DBS = `
SELECT name FROM sys.databases
WHERE state_desc = 'ONLINE'
  AND database_id > 4               -- excluye master, tempdb, model, msdb
  AND name NOT IN ('SSISDB','ReportServer','ReportServerTempDB')
ORDER BY name;
`;

module.exports = {
  QUERY_SERVER_LOGINS,
  QUERY_DB_USERS,
  QUERY_USER_DBS,
};
