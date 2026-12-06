-- Paso 15 · Comprobación de la versión vigente: los agregados suman los tickets de ticket_current con DOS válido
-- (deben coincidir entre sí y con los conteos del registro del job de publicación)
SELECT
  (SELECT count(*) FROM ticket_current
    WHERE "version" = '${VERSION}' AND dos_year <> 'UNKNOWN')            AS tickets_current,
  (SELECT sum(tickets) FROM ticket_status_monthly_vigente)            AS tickets_monthly,
  (SELECT count(*) FROM ticket_status_monthly_vigente)                AS filas_monthly,
  (SELECT count(DISTINCT practica) FROM ticket_status_monthly_vigente) AS practicas
