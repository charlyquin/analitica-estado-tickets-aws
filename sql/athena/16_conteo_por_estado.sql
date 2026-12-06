-- Paso 16 · Consulta tipo del dashboard: tickets por etapa y estado en un año del DOS
-- El filtro por dos_year limita la lectura a esa partición
SELECT etapa, estado_analitico, sum(tickets) AS tickets
FROM ticket_status_monthly_vigente
WHERE dos_year = '${ANIO_DOS}'
GROUP BY etapa, estado_analitico
ORDER BY etapa, estado_analitico
