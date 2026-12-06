-- Paso 17 · Consulta tipo del dashboard: tickets por mes del DOS y etapa en un año del DOS
SELECT mes_dos, etapa, sum(tickets) AS tickets
FROM ticket_status_monthly_vigente
WHERE dos_year = '${ANIO_DOS}'
GROUP BY mes_dos, etapa
ORDER BY mes_dos, etapa
