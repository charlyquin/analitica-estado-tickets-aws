// Dashboard de P3.6: consulta la API de conteos (P3.5) a través del proxy /api/ de nginx, que añade el token.
// Gráficos con D3 v7 (copia local en vendor/, sin CDN) y tablas en HTML.
'use strict';
const API = 'api/v1';
const ETAPAS = ['MdWeb', 'RCMLINX', 'Cerrado', 'Sin clasificar'];          // orden fijo de la Tabla 5
const COLOR = { 'MdWeb': 'var(--s1)', 'RCMLINX': 'var(--s2)', 'Cerrado': 'var(--s3)', 'Sin clasificar': 'var(--s4)' };
const MESES = ['ene', 'feb', 'mar', 'abr', 'may', 'jun', 'jul', 'ago', 'sep', 'oct', 'nov', 'dic'];
const $ = (id) => document.getElementById(id);
const fmt = (n) => n.toLocaleString('es-CO');
const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const nombreMes = (m) => { const [a, n] = String(m).split('-'); return n ? `${MESES[+n - 1]} ${a}` : String(m); };
const colorEtapa = (e) => COLOR[e] || 'var(--s4)';
let consultas = [];   // origen (hit/miss) y ms de cada respuesta, para el pie de página

async function api(ruta, params = {}) {
  const q = new URLSearchParams(Object.entries(params).filter(([, v]) => v !== '' && v != null));
  const r = await fetch(`${API}/${ruta}${q.toString() ? '?' + q : ''}`, { headers: { accept: 'application/json' } });
  const cuerpo = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(cuerpo.error || `error ${r.status}`);
  if (cuerpo.cache) consultas.push(`${cuerpo.cache} ${cuerpo.ms} ms`);
  return cuerpo;
}

function filtros() {
  const f = Object.fromEntries(new FormData($('filtros')).entries());
  return f;
}

function llenarSelect(sel, valores, todos, etiqueta = (v) => v) {
  const actual = sel.value;
  sel.innerHTML = `<option value="">${todos}</option>` +
    valores.map((v) => `<option value="${esc(v)}">${esc(etiqueta(v))}</option>`).join('');
  if (valores.includes(actual)) sel.value = actual;
}

function aviso(texto, error = false) {
  const a = $('aviso');
  a.hidden = !texto; a.textContent = texto || ''; a.classList.toggle('error', error);
}

// ---------- tooltip ----------
const tip = $('tooltip');
function mostrarTip(ev, html) { tip.innerHTML = html; tip.hidden = false; moverTip(ev); }
function moverTip(ev) {
  const x = Math.min(ev.clientX + 14, window.innerWidth - tip.offsetWidth - 8);
  tip.style.left = x + 'px'; tip.style.top = (ev.clientY + 14) + 'px';
}
function ocultarTip() { tip.hidden = true; }

function leyenda(id, etapas) {
  $(id).innerHTML = etapas.map((e) => `<span><i class="punto" style="background:${colorEtapa(e)}"></i>${esc(e)}</span>`).join('');
}

// ---------- totales ----------
function pintarTiles(porEtapa, total) {
  const tiles = [`<div class="tile"><div class="etq">Total de tickets</div><div class="val">${fmt(total)}</div><div class="pct">con los filtros elegidos</div></div>`];
  for (const e of ETAPAS) {
    if (!(e in porEtapa) && e === 'Sin clasificar') continue;
    const v = porEtapa[e] || 0;
    const pct = total ? Math.round((v / total) * 1000) / 10 : 0;
    tiles.push(`<div class="tile"><div class="etq"><i class="punto" style="background:${colorEtapa(e)}"></i>${esc(e)}</div>` +
      `<div class="val">${fmt(v)}</div><div class="pct">${pct.toLocaleString('es-CO')} % del total</div></div>`);
  }
  $('tiles').innerHTML = tiles.join('');
}

// ---------- columnas apiladas por mes (D3) ----------
const DUR = 450;
function pintarMeses(filas) {
  // meses continuos entre el primero y el último: un mes sin tickets se ve como hueco con 0, no desaparece del eje
  const conDatos = [...new Set(filas.map((f) => f.mes_dos))].filter((v) => /^\d{4}-\d{2}$/.test(v)).sort();
  const meses = [];
  if (conDatos.length) {
    let [a, n] = conDatos[0].split('-').map(Number); const [af, nf] = conDatos[conDatos.length - 1].split('-').map(Number);
    while (a < af || (a === af && n <= nf)) { meses.push(`${a}-${String(n).padStart(2, '0')}`); if (++n > 12) { n = 1; a++; } }
  }
  const etapas = ETAPAS.filter((e) => filas.some((f) => f.etapa === e));
  leyenda('leyenda-mes', etapas);
  const dato = {}; for (const f of filas) (dato[f.mes_dos] ||= { mes: f.mes_dos })[f.etapa] = f.tickets;
  const serie = meses.map((m) => { const d = dato[m] || { mes: m }; etapas.forEach((e) => { d[e] ||= 0; }); d.total = d3.sum(etapas, (e) => d[e]); return d; });
  const cont = d3.select('#grafico-mes');
  if (!serie.length) { cont.html('<p class="vacio">Sin tickets con estos filtros.</p>'); $('tabla-mes').innerHTML = ''; return; }
  const W = 960, H = 310, m = { t: 22, r: 10, b: 30, l: 44 };
  let svg = cont.select('svg');
  if (svg.empty()) {
    cont.html('');
    svg = cont.append('svg').attr('viewBox', `0 0 ${W} ${H}`).attr('role', 'img').attr('aria-label', 'Tickets por mes del DOS y etapa');
    svg.append('g').attr('class', 'rejilla');
    svg.append('g').attr('class', 'eje-x').attr('transform', `translate(0,${H - m.b})`);
    svg.append('g').attr('class', 'barras');
    svg.append('g').attr('class', 'totales');
    svg.append('g').attr('class', 'zonas');
  }
  const x = d3.scaleBand().domain(meses).range([m.l, W - m.r]).paddingInner(0.35).paddingOuter(0.2);
  const y = d3.scaleLinear().domain([0, d3.max(serie, (d) => d.total) || 1]).nice(4).range([H - m.b, m.t]);
  const ancho = Math.min(40, x.bandwidth());
  const dx = (x.bandwidth() - ancho) / 2;
  const t = svg.transition().duration(DUR).ease(d3.easeCubicOut);

  // rejilla con las marcas del eje Y (sin línea de eje)
  svg.select('.rejilla').transition(t).call(d3.axisLeft(y).ticks(4).tickSize(-(W - m.l - m.r)).tickFormat((v) => fmt(v)))
    .attr('transform', `translate(${m.l},0)`)
    .call((g) => g.select('.domain').remove())
    .call((g) => g.selectAll('.tick line').attr('stroke', 'var(--grid)'))
    .call((g) => g.selectAll('.tick text').attr('x', -6));
  svg.select('.eje-x').transition(t).call(d3.axisBottom(x).tickSize(0).tickPadding(10).tickFormat(nombreMes))
    .call((g) => g.select('.domain').attr('stroke', '#b9bec5'));

  // segmentos: una capa por etapa; 2 px de separación entre segmentos y extremo superior redondeado
  const pila = d3.stack().keys(etapas)(serie);
  const ultimaVisible = (d) => etapas.filter((e) => d.data[e] > 0).pop();
  svg.select('.barras').selectAll('g.capa').data(pila, (s) => s.key).join(
    (enter) => enter.append('g').attr('class', 'capa'),
    (update) => update,
    (exit) => exit.transition(t).style('opacity', 0).remove())
    .attr('fill', (s) => colorEtapa(s.key))
    .each(function (s) {
      d3.select(this).selectAll('path').data(s.map((d) => ({ ...d, key: s.key })), (d) => d.data.mes).join(
        (enter) => enter.append('path').attr('d', (d) => segmento(x(d.data.mes) + dx, y(0), ancho, 0, false)),
        (update) => update,
        (exit) => exit.transition(t).attr('d', (d) => segmento(x(d.data.mes) + dx || 0, y(0), ancho, 0, false)).remove())
        .transition(t)
        .attr('d', (d) => {
          const y0 = y(d[0]), y1 = y(d[1]);
          const hueco = d[0] > 0 ? 2 : 0;
          return segmento(x(d.data.mes) + dx, y1, ancho, Math.max(0, y0 - y1 - hueco), ultimaVisible(d) === d.key);
        });
    });

  svg.select('.totales').selectAll('text').data(serie, (d) => d.mes).join(
    (enter) => enter.append('text').attr('class', 'valor').attr('text-anchor', 'middle').attr('y', y(0)).style('opacity', 0)
      .attr('x', (d) => x(d.mes) + x.bandwidth() / 2),
    (update) => update,
    (exit) => exit.remove())
    .text((d) => fmt(d.total))
    .transition(t).style('opacity', 1)
    .attr('x', (d) => x(d.mes) + x.bandwidth() / 2).attr('y', (d) => y(d.total) - 7);

  // zonas de interacción (la banda completa) con resaltado y tooltip
  svg.select('.zonas').selectAll('rect').data(serie, (d) => d.mes).join('rect')
    .attr('x', (d) => x(d.mes) - (x.step() - x.bandwidth()) / 2).attr('width', x.step())
    .attr('y', m.t).attr('height', H - m.b - m.t).attr('fill', 'transparent').attr('tabindex', 0)
    .on('mouseenter focus', function (ev, d) {
      svg.selectAll('.capa path').transition('resalte').duration(120).style('opacity', (p) => (p.data.mes === d.mes ? 1 : 0.35));
      mostrarTip(ev.clientX ? ev : posicion(this), htmlMes(d, etapas));
    })
    .on('mousemove', moverTip)
    .on('mouseleave blur', () => { svg.selectAll('.capa path').transition('resalte').duration(120).style('opacity', 1); ocultarTip(); });

  $('tabla-mes').innerHTML = '<table><thead><tr><th>Mes del DOS</th>' + etapas.map((e) => `<th class="num">${esc(e)}</th>`).join('') +
    '<th class="num">Total</th></tr></thead><tbody>' + serie.map((d) => `<tr><td>${esc(nombreMes(d.mes))}</td>` +
    etapas.map((e) => `<td class="num">${fmt(d[e])}</td>`).join('') + `<td class="num">${fmt(d.total)}</td></tr>`).join('') + '</tbody></table>';
}

function htmlMes(d, etapas) {
  return `<strong>${esc(nombreMes(d.mes))}</strong> · ${fmt(d.total)} tickets<br>` +
    etapas.filter((e) => d[e]).map((e) => `<i class="punto" style="background:${colorEtapa(e)}"></i> ${esc(e)}: ${fmt(d[e])} ` +
      `(${Math.round((d[e] / d.total) * 100)} %)`).join('<br>');
}
function posicion(el) { const r = el.getBoundingClientRect(); return { clientX: r.left + r.width / 2, clientY: r.top + 20 }; }

function segmento(x, y, w, h, redondo) {   // rectángulo con el extremo del dato redondeado (4 px)
  const r = redondo ? Math.min(4, h, w / 2) : 0;
  return `M${x},${y + h}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + h}Z`;
}

// ---------- tabla por estado ----------
function pintarEstados(filas) {
  if (!filas.length) { $('tabla-estado').innerHTML = '<p class="vacio">Sin tickets con estos filtros.</p>'; return; }
  const orden = filas.slice().sort((a, b) => ETAPAS.indexOf(a.etapa) - ETAPAS.indexOf(b.etapa) || b.tickets - a.tickets);
  const max = d3.max(orden, (f) => f.tickets);
  $('tabla-estado').innerHTML = '<table><thead><tr><th>Etapa</th><th>Estado</th><th class="num">Tickets</th><th class="barra-celda"><span class="sr">Proporción</span></th></tr></thead><tbody>' +
    orden.map((f) => `<tr><td><i class="punto" style="background:${colorEtapa(f.etapa)}"></i> ${esc(f.etapa)}</td><td>${esc(f.estado_analitico)}</td>` +
      `<td class="num">${fmt(f.tickets)}</td><td class="barra-celda"><div data-w="${(f.tickets / max) * 100}" style="width:0;background:${colorEtapa(f.etapa)}"></div></td></tr>`).join('') +
    '</tbody></table>';
  requestAnimationFrame(() => document.querySelectorAll('#tabla-estado [data-w]').forEach((b) => { b.style.width = b.dataset.w + '%'; }));
}

// ---------- barras horizontales apiladas por facility (D3) ----------
function pintarFacilities(filas) {
  const fac = {}; for (const f of filas) (fac[f.facility] ||= { k: f.facility })[f.etapa] = f.tickets;
  const etapas = ETAPAS.filter((e) => filas.some((f) => f.etapa === e));
  leyenda('leyenda-facility', etapas);
  const lista = Object.values(fac).map((d) => { etapas.forEach((e) => { d[e] ||= 0; }); d.total = d3.sum(etapas, (e) => d[e]); return d; })
    .sort((a, b) => d3.descending(a.total, b.total));
  const cont = d3.select('#grafico-facility');
  if (!lista.length) { cont.html('<p class="vacio">Sin tickets con estos filtros.</p>'); return; }
  const W = 520, fila = 32, m = { l: 120, r: 50 }, H = lista.length * fila + 4, alto = 16;
  let svg = cont.select('svg');
  if (svg.empty()) { cont.html(''); svg = cont.append('svg').attr('role', 'img').attr('aria-label', 'Tickets por facility y etapa'); svg.append('g').attr('class', 'barras'); svg.append('g').attr('class', 'etq'); svg.append('g').attr('class', 'zonas'); }
  svg.attr('viewBox', `0 0 ${W} ${H}`);
  const yb = d3.scaleBand().domain(lista.map((d) => d.k)).range([0, H]).paddingInner(0.1);
  const x = d3.scaleLinear().domain([0, d3.max(lista, (d) => d.total) || 1]).range([m.l, W - m.r]);
  const t = svg.transition().duration(DUR).ease(d3.easeCubicOut);
  const pila = d3.stack().keys(etapas)(lista);
  const ultima = (d) => etapas.filter((e) => d.data[e] > 0).pop();
  svg.select('.barras').selectAll('g.capa').data(pila, (s) => s.key).join('g').attr('class', 'capa').attr('fill', (s) => colorEtapa(s.key))
    .each(function (s) {
      d3.select(this).selectAll('rect').data(s.map((d) => ({ ...d, key: s.key })), (d) => d.data.k).join(
        (enter) => enter.append('rect').attr('x', m.l).attr('width', 0),
        (update) => update,
        (exit) => exit.remove())
        .attr('height', alto).attr('y', (d) => yb(d.data.k) + (yb.bandwidth() - alto) / 2)
        .attr('rx', (d) => (ultima(d) === d.key ? 3 : 0))
        .transition(t)
        .attr('x', (d) => x(d[0]) + (d[0] > 0 ? 2 : 0))
        .attr('width', (d) => Math.max(0, x(d[1]) - x(d[0]) - (d[0] > 0 ? 2 : 0)));
    });
  const etq = svg.select('.etq').selectAll('g').data(lista, (d) => d.k).join((enter) => {
    const g = enter.append('g'); g.append('text').attr('class', 'nombre').attr('text-anchor', 'end');
    g.append('text').attr('class', 'valor'); return g; });
  etq.select('.nombre').attr('x', m.l - 8).attr('y', (d) => yb(d.k) + yb.bandwidth() / 2 + 4).text((d) => d.k);
  etq.select('.valor').text((d) => fmt(d.total)).attr('y', (d) => yb(d.k) + yb.bandwidth() / 2 + 4)
    .transition(t).attr('x', (d) => x(d.total) + 6);
  svg.select('.zonas').selectAll('rect').data(lista, (d) => d.k).join('rect')
    .attr('x', 0).attr('width', W).attr('y', (d) => yb(d.k)).attr('height', yb.step()).attr('fill', 'transparent').attr('tabindex', 0)
    .on('mouseenter focus', function (ev, d) {
      svg.selectAll('.capa rect').transition('resalte').duration(120).style('opacity', (p) => (p.data.k === d.k ? 1 : 0.35));
      mostrarTip(ev.clientX ? ev : posicion(this), `<strong>${esc(d.k)}</strong> · ${fmt(d.total)} tickets<br>` +
        etapas.filter((e) => d[e]).map((e) => `<i class="punto" style="background:${colorEtapa(e)}"></i> ${esc(e)}: ${fmt(d[e])}`).join('<br>'));
    })
    .on('mousemove', moverTip)
    .on('mouseleave blur', () => { svg.selectAll('.capa rect').transition('resalte').duration(120).style('opacity', 1); ocultarTip(); });
}

// ---------- carga ----------
let opcionesDe = null;
async function cargarOpciones(anio) {
  if (opcionesDe === anio) return;
  const r = await api('conteos', { dos_year: anio, agrupar: 'practica,facility,mes_dos,etapa,estado_analitico' });
  const uniq = (c) => [...new Set(r.filas.map((f) => f[c]).filter(Boolean))].sort();
  llenarSelect($('f-practica'), uniq('practica'), 'Todas');
  llenarSelect($('f-facility'), uniq('facility'), 'Todas');
  llenarSelect($('f-mes'), uniq('mes_dos'), 'Todos', nombreMes);
  llenarSelect($('f-etapa'), ETAPAS.filter((e) => uniq('etapa').includes(e)), 'Todas');
  llenarSelect($('f-estado'), uniq('estado_analitico'), 'Todos');
  opcionesDe = anio;
}

async function cargar() {
  const raiz = document.querySelector('.viz-root');
  raiz.classList.add('cargando'); aviso(''); consultas = [];
  try {
    await cargarOpciones($('f-anio').value);
    const f = filtros();
    const [meses, estados, facilities] = await Promise.all([
      api('conteos', { ...f, agrupar: 'mes_dos,etapa' }),
      api('conteos', { ...f, agrupar: 'etapa,estado_analitico' }),
      api('conteos', { ...f, agrupar: 'facility,etapa' }),
    ]);
    const porEtapa = {}; for (const x of meses.filas) porEtapa[x.etapa] = (porEtapa[x.etapa] || 0) + x.tickets;
    pintarTiles(porEtapa, meses.total);
    pintarMeses(meses.filas); pintarEstados(estados.filas); pintarFacilities(facilities.filas);
    $('pie').textContent = `Versión ${meses.version} · consultas: ${consultas.join(', ')} · actualizado ${new Date().toLocaleTimeString('es-CO')}`;
  } catch (e) {
    aviso('No se pudieron obtener los conteos: ' + e.message, true);
  } finally { raiz.classList.remove('cargando'); }
}

async function iniciar() {
  try {
    const v = await api('version');
    $('corte-fecha').textContent = v.corte || '—';
    const pub = v.publicado_utc ? new Date(v.publicado_utc).toLocaleString('es-CO', { dateStyle: 'medium', timeStyle: 'short' }) : '';
    $('corte-detalle').textContent = `Versión ${v.version}${pub ? ' · publicada ' + pub : ''}`;
  } catch (e) { aviso('No se pudo leer la versión publicada: ' + e.message, true); }
  const este = new Date().getFullYear();
  $('f-anio').innerHTML = [este, este - 1, este - 2, este - 3, este - 4].map((a) => `<option>${a}</option>`).join('');
  $('filtros').addEventListener('change', (e) => {
    if (e.target.id === 'f-anio') ['f-mes', 'f-practica', 'f-facility', 'f-etapa', 'f-estado'].forEach((id) => { $(id).value = ''; });
    cargar();
  });
  $('limpiar').addEventListener('click', () => { ['f-mes', 'f-practica', 'f-facility', 'f-etapa', 'f-estado'].forEach((id) => { $(id).value = ''; }); cargar(); });
  cargar();
}
iniciar();
