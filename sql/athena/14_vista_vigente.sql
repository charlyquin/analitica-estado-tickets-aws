-- Paso 14 · Vista con la versión vigente de los agregados (la que indica curated/_publicacion/vigente.json)
-- Se vuelve a crear después de cada publicación; quien consulta la vista ve siempre una versión completa
CREATE OR REPLACE VIEW ticket_status_monthly_vigente AS
SELECT "version", practica, facility, dos_year, mes_dos, mes, etapa, estado_analitico, tickets, eventos
FROM ticket_status_monthly
WHERE "version" = '${VERSION}'
