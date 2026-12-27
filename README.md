# Hitparty

App web compañera para juegos de cartas musicales de línea de tiempo.

- Escanea el QR de una carta (cámara en vivo o foto) y reproduce un fragmento de 15 s dentro de la app.
- Reconoce las cartas de 19 ediciones de Hitster (datos: [songseeker-hitster-playlists](https://github.com/andygruber/songseeker-hitster-playlists), MIT).
- Pool de 4 canciones por año de 1900 a 2025 fuera del repertorio de esas ediciones, más el top 20 Billboard Year-End 2010–2025.
- Partidas online: alguien crea una sala y los demás entran con el código, el enlace o el QR (hasta 12 jugadores). Se juega por turnos, con fichas para quitarse cartas.
- Agrega tus canciones e imprime cartas nuevas a doble cara.

No está afiliada a Hitster, Jumbo ni Billboard.

## Publicar
Es una página estática: activa GitHub Pages (Settings → Pages → rama `main`, carpeta `/`).

## Archivos
- `index.html`: la app
- `data/hitster.json`: cartas originales → canción y video de YouTube
- `data/pool.json`, `data/billboard.json`: canciones nuevas
- `online.js`: partidas online
- `lib/`: jsQR (Apache-2.0), qrcode-generator (MIT) y MQTT.js (MIT)

## Partidas online
No hay servidor propio. El teléfono de quien crea la sala lleva la partida, y los mensajes viajan cifrados por tres servidores MQTT públicos y gratuitos a la vez (EMQX, HiveMQ y Mosquitto). Basta con que uno funcione, pero ninguno garantiza disponibilidad. Para cambiarlos, edita `BROKERS` en `online.js`.
