# TP3 Specific Context (BCC362)

- **Objetivo:** Finalizar TP3 con Cluster Store MongoDB replicado en AWS EC2 usando 4 VMs (3 Kafka+Mongo, 1 Monitor/Grafana).
- **Cluster:** 3 réplicas (`rs0`), `w:"majority"`, `j:true`, `readConcern:"majority"`, `readPreference:"primary"`.
- **Deduplicación:** Implementada vía `find_one_and_update` atómico en R usando `history.request_id != rid`.
- **Monitorización:** Exporter en `monitor` (`18.191.253.61`) en puerto 9219. Prometheus scrapea 9219.
- **Entorno:** Exporter requiere `pymongo` y `prometheus-client` instalado en un **venv** dentro del servicio `systemd`.
- **Dashboard:** Usar `tp3-store.json` (UID `tp3-store`) y **Datasource UID `PBFA97CFB590B2093`**.
- **Próximo paso:** Ejecutar `run_all_scenarios.sh --reps 1` para datos en vivo.
- **Costo:** **IMPORTANTE:** Las 4 VMs EC2 están generando costo horario; consultar al usuario para **destruirlas** al finalizar.