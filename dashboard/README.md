# Dashboard

Página estática (HTML, CSS y JavaScript con D3 v7.9.2 en `web/vendor/`, sin CDN) servida por nginx. nginx también hace de proxy hacia la API de conteos (`api/`): el navegador solo llama a `/api/v1/version` y `/api/v1/conteos` de su propio servidor, y nginx reenvía la petición a API Gateway añadiendo la cabecera `x-api-token`, de modo que el token no llega al navegador. El acceso a la página exige usuario y contraseña (basic auth de nginx).

| Archivo | Contenido |
|---|---|
| `web/index.html`, `web/estilos.css`, `web/app.js` | Página: filtros (año del DOS en una ventana de 4 años, mes, práctica, facility, etapa y estado), totales por etapa, columnas por mes del DOS con vista en tabla, tabla por estado y barras por facility |
| `web/vendor/` | D3 v7.9.2 y su licencia (ISC) |
| `nginx/default.conf.template` | Sitio de nginx: basic auth, cabeceras de seguridad (CSP `'self'`), `resolver` de Docker y proxy de solo lectura (GET) a dos rutas de la API |
| `docker-compose.yml` | Contenedor `nginx:1.27-alpine` (128 MB, 0,25 CPU) con etiquetas de traefik para publicarlo con HTTPS |
| `api.env.example` | Variables del proxy: URL y host de la API y token |

## Despliegue

Fuera del repositorio, en `/srv/tfm/dashboard/`:

```
install -d -m 750 /srv/tfm/dashboard
cp api.env.example /srv/tfm/dashboard/api.env && chmod 600 /srv/tfm/dashboard/api.env   # completar URL, host y token
docker run --rm httpd:2.4-alpine htpasswd -nbB usuario 'clave' > /srv/tfm/dashboard/htpasswd && chmod 644 /srv/tfm/dashboard/htpasswd
DOMINIO=dashboard.ejemplo.org docker compose up -d
```

La plantilla de nginx se monta como archivo: tras actualizarla hay que recrear el contenedor (`docker compose up -d --force-recreate`); los cambios en `web/` se ven sin reiniciar.
