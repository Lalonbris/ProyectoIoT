#include "driver/gpio.h"
#include "driver/i2c_master.h"
#include "esp_adc/adc_oneshot.h"
#include "esp_crt_bundle.h"
#include "esp_event.h"
#include "esp_http_client.h"
#include "esp_log.h"
#include "esp_netif.h"
#include "esp_sntp.h"
#include "esp_timer.h"
#include "esp_wifi.h"
#include "freertos/FreeRTOS.h"
#include "freertos/queue.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "mqtt_client.h"
#include "nvs.h"
#include "nvs_flash.h"
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <time.h>

// Bluetooth Low Energy (NimBLE)
#include "host/ble_hs.h"
#include "nimble/nimble_port.h"
#include "nimble/nimble_port_freertos.h"
#include "services/gap/ble_svc_gap.h"
#include "services/gatt/ble_svc_gatt.h"

// =========================================================================
// 1. CREDENCIALES POR DEFECTO Y METADATOS EPCIS
// =========================================================================
#define DEFAULT_WIFI_SSID "POCO X7 Pro"
#define DEFAULT_WIFI_PASS "51015202530"
#define DEFAULT_TB_ACCESS_TOKEN "5bo3tszz783nfvmhn1fb"
#define DEFAULT_DISCORD_WEBHOOK_URL                                            \
  "https://discordapp.com/api/webhooks/1575652196274667545/"                   \
  "HZHbynhgjNQncOSDPbZ3FCFb6QJbYf1KXLACxYql0sxhcx6ActCliGHZ-x0ojusws_8W"

#define TB_MQTT_URI "mqtt://mqtt.thingsboard.cloud:1883"
#define TB_MQTT_TOPIC "v1/devices/me/telemetry"
#define EPCIS_ZONA "Invernadero_Zona_1"
#define EPCIS_GATEWAY_ID "Gateway_C6_Principal"

// --- 2. PINES Y PARAMETROS DE CONTROL ---
#define I2C_SDA_PIN GPIO_NUM_6
#define I2C_SCL_PIN GPIO_NUM_7
#define PN532_ADDR 0x24
#define SENSOR_SUELO_CHAN ADC_CHANNEL_2 // GPIO 2 -> AO del sensor de suelo
#define RELE_BOMBA_PIN GPIO_NUM_18      // GPIO 18 -> Relevador activo en bajo
#define BOTON_BLE_PIN GPIO_NUM_9        // Boton BOOT del ESP32-C6 (activo bajo)

#define MAX_PLANTAS 10
#define MUESTRAS_ADC 10
#define ADC_SUELO_SECO 4095
#define ADC_SUELO_MOJADO 1200

#define HISTERESIS_RIEGO 5
#define MAX_RIEGO_MS 20000      // Tiempo maximo continuo de bomba (20 s)
#define COOLDOWN_RIEGO_MS 30000 // Espera tras bloqueo de seguridad (30 s)
#define BLE_VENTANA_ADV_US (90LL * 1000000LL) // 90 s de BLE bajo demanda

static const char *TAG = "INVERNADERO_IOT";

// --- 3. ESTRUCTURAS DE DATOS Y ESTADO COMPARTIDO ---
typedef struct {
  char uid[24]; // Soporta UIDs de 7 bytes (NTAG213: "XX:XX:XX:XX:XX:XX:XX" + \0)
  char nombre[30];
  int umbral; // 1-100 = Humedad minima | 0 = Modo Mantenimiento (Operador)
} Planta;

typedef struct {
  char wifi_ssid[33];
  char wifi_pass[65];
  char tb_token[64];
} ConfigRed;

typedef struct {
  char evento[32];
  char planta[30];
  char uid[24];
  char operador[30];
  char operador_uid[24];
  int humedad;
  int umbral;
  bool bomba;
  bool mantto;
  int64_t ts_ms;
  bool enviar_discord;
  char alerta_discord[260];
} EventoEPCIS;

static Planta mis_plantas[MAX_PLANTAS];
static int total_registradas = 0;
static int planta_actual = -1;
static char ultimo_uid_leido[24] = "";
static char operador_activo[30] = "Ninguno";
static char operador_uid_activo[24] = "N/A";
static char estado_ble[180] = "Iniciando invernadero... Pasa una etiqueta NFC";

static ConfigRed cfg_red;
static int humedad_actual = 0;
static bool bomba_encendida = false;
static bool wifi_conectado = false;
static bool mqtt_conectado = false;
static bool sntp_iniciado = false;
static bool ble_conectado = false;
static bool ble_listo = false;
static int64_t ble_adv_expira_us = 0;

static SemaphoreHandle_t xMutexBD;
static QueueHandle_t xQueueEventos;
static uint8_t ble_addr_type;
static esp_mqtt_client_handle_t mqtt_client = NULL;
static i2c_master_dev_handle_t pn532_dev = NULL;

// --- PROTOTIPOS ---
static void ble_activar_ventana(const char *motivo);
static void ble_verificar_ventana(void);
static void iniciar_mqtt(void);
static void reiniciar_mqtt_con_token(void);
static void aplicar_wifi_config_y_reconectar(void);
static bool pn532_iniciar(void);
static bool pn532_leer_uid(char *uid_texto, size_t max_len);

// --- 4. UTILIDADES DE TIEMPO (SNTP), TEXTO Y COLA EPCIS ---
static void copiar_seguro(char *dst, size_t dst_size, const char *src) {
  if (dst_size == 0)
    return;
  if (src == NULL) {
    dst[0] = '\0';
    return;
  }
  size_t len = strnlen(src, dst_size - 1);
  memcpy(dst, src, len);
  dst[len] = '\0';
}

static int64_t obtener_epoch_ms(void) {
  struct timeval tv;
  gettimeofday(&tv, NULL);
  // Considerar valido si ya sincronizo (>= 2024-01-01)
  if (tv.tv_sec >= 1704067200) {
    return (int64_t)tv.tv_sec * 1000LL + (tv.tv_usec / 1000LL);
  }
  return 0;
}

static void iniciar_sntp_si_falta(void) {
  if (!sntp_iniciado) {
    setenv("TZ", "CST6", 1); // Hora estandar centro Mexico (UTC-6)
    tzset();
    esp_sntp_setoperatingmode(ESP_SNTP_OPMODE_POLL);
    esp_sntp_setservername(0, "pool.ntp.org");
    esp_sntp_init();
    sntp_iniciado = true;
    ESP_LOGI(TAG, "[SNTP] Sincronizacion horaria iniciada");
  }
}

// Debe llamarse con xMutexBD tomado (o pasando valores consistentes)
static void encolar_evento_epcis_bloqueado(const char *tipo_evento,
                                           bool con_discord,
                                           const char *texto_discord) {
  if (xQueueEventos == NULL)
    return;

  EventoEPCIS ev = {0};
  snprintf(ev.evento, sizeof(ev.evento), "%s", tipo_evento);

  if (planta_actual != -1) {
    snprintf(ev.planta, sizeof(ev.planta), "%s",
             mis_plantas[planta_actual].nombre);
    snprintf(ev.uid, sizeof(ev.uid), "%s", mis_plantas[planta_actual].uid);
    ev.umbral = mis_plantas[planta_actual].umbral;
    ev.mantto = (ev.umbral == 0);
  } else {
    snprintf(ev.planta, sizeof(ev.planta), "Sin_Planta");
    snprintf(ev.uid, sizeof(ev.uid), "N/A");
    ev.umbral = 0;
    ev.mantto = false;
  }

  snprintf(ev.operador, sizeof(ev.operador), "%s", operador_activo);
  snprintf(ev.operador_uid, sizeof(ev.operador_uid), "%s",
           operador_uid_activo);
  ev.humedad = humedad_actual;
  ev.bomba = bomba_encendida;
  ev.ts_ms = obtener_epoch_ms();
  ev.enviar_discord = con_discord;
  if (con_discord && texto_discord != NULL) {
    snprintf(ev.alerta_discord, sizeof(ev.alerta_discord), "%s", texto_discord);
  }

  if (xQueueSend(xQueueEventos, &ev, 0) != pdTRUE) {
    // Si la cola se llena, descartar el mas antiguo para no perder el actual
    EventoEPCIS descarte;
    xQueueReceive(xQueueEventos, &descarte, 0);
    xQueueSend(xQueueEventos, &ev, 0);
    ESP_LOGW(TAG, "[COLA] Cola llena, se reemplazo evento antiguo");
  }
}

// --- 5. PERSISTENCIA EN MEMORIA FLASH (NVS) ---
static void cargar_bd_nvs(void) {
  nvs_handle_t h;
  if (nvs_open("plantas_db", NVS_READONLY, &h) == ESP_OK) {
    int32_t total = 0;
    size_t tam = sizeof(mis_plantas);
    if (nvs_get_i32(h, "total", &total) == ESP_OK &&
        nvs_get_blob(h, "lista", mis_plantas, &tam) == ESP_OK) {
      if (total >= 0 && total <= MAX_PLANTAS) {
        total_registradas = (int)total;
      }
    }
    nvs_close(h);
  }
  ESP_LOGI(TAG, "[NVS] Plantas cargadas de flash: %d", total_registradas);
}

static void guardar_bd_nvs(void) {
  nvs_handle_t h;
  if (nvs_open("plantas_db", NVS_READWRITE, &h) == ESP_OK) {
    nvs_set_i32(h, "total", total_registradas);
    nvs_set_blob(h, "lista", mis_plantas, sizeof(mis_plantas));
    nvs_commit(h);
    nvs_close(h);
  }
}

static void borrar_bd_nvs(void) {
  nvs_handle_t h;
  if (nvs_open("plantas_db", NVS_READWRITE, &h) == ESP_OK) {
    nvs_erase_all(h);
    nvs_commit(h);
    nvs_close(h);
  }
  total_registradas = 0;
  planta_actual = -1;
  ultimo_uid_leido[0] = '\0';
}

static void cargar_config_red_nvs(void) {
  snprintf(cfg_red.wifi_ssid, sizeof(cfg_red.wifi_ssid), "%s",
           DEFAULT_WIFI_SSID);
  snprintf(cfg_red.wifi_pass, sizeof(cfg_red.wifi_pass), "%s",
           DEFAULT_WIFI_PASS);
  snprintf(cfg_red.tb_token, sizeof(cfg_red.tb_token), "%s",
           DEFAULT_TB_ACCESS_TOKEN);

  nvs_handle_t h;
  if (nvs_open("red_cfg", NVS_READONLY, &h) == ESP_OK) {
    size_t len = sizeof(cfg_red.wifi_ssid);
    nvs_get_str(h, "ssid", cfg_red.wifi_ssid, &len);
    len = sizeof(cfg_red.wifi_pass);
    nvs_get_str(h, "pass", cfg_red.wifi_pass, &len);
    len = sizeof(cfg_red.tb_token);
    nvs_get_str(h, "token", cfg_red.tb_token, &len);
    nvs_close(h);
  }
  ESP_LOGI(TAG, "[NVS] Red configurada: SSID='%s'", cfg_red.wifi_ssid);
}

static void guardar_config_red_nvs(void) {
  nvs_handle_t h;
  if (nvs_open("red_cfg", NVS_READWRITE, &h) == ESP_OK) {
    nvs_set_str(h, "ssid", cfg_red.wifi_ssid);
    nvs_set_str(h, "pass", cfg_red.wifi_pass);
    nvs_set_str(h, "token", cfg_red.tb_token);
    nvs_commit(h);
    nvs_close(h);
  }
}

// --- 6. CONEXION WI-FI, DHCP (esp_netif) Y MQTT ---
static void wifi_event_handler(void *arg, esp_event_base_t event_base,
                               int32_t event_id, void *event_data) {
  if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
    esp_wifi_connect();
  } else if (event_base == WIFI_EVENT &&
             event_id == WIFI_EVENT_STA_DISCONNECTED) {
    wifi_conectado = false;
    mqtt_conectado = false;
    ESP_LOGW(TAG, "[WI-FI] Desconectado, reintentando...");
    esp_wifi_connect();
  } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
    ip_event_got_ip_t *event = (ip_event_got_ip_t *)event_data;
    wifi_conectado = true;
    ESP_LOGI(TAG, ">>> [WI-FI LISTO] IP asignada por DHCP: " IPSTR " <<<",
             IP2STR(&event->ip_info.ip));
    iniciar_sntp_si_falta();
    if (mqtt_client == NULL) {
      iniciar_mqtt();
    } else {
      esp_mqtt_client_reconnect(mqtt_client);
    }
  }
}

static void aplicar_wifi_config_y_reconectar(void) {
  wifi_config_t wifi_config = {0};
  xSemaphoreTake(xMutexBD, portMAX_DELAY);
  copiar_seguro((char *)wifi_config.sta.ssid, sizeof(wifi_config.sta.ssid),
                cfg_red.wifi_ssid);
  copiar_seguro((char *)wifi_config.sta.password,
                sizeof(wifi_config.sta.password), cfg_red.wifi_pass);
  xSemaphoreGive(xMutexBD);

  wifi_config.sta.threshold.authmode =
      (strlen((char *)wifi_config.sta.password) > 0) ? WIFI_AUTH_WPA2_PSK
                                                     : WIFI_AUTH_OPEN;
  esp_wifi_disconnect();
  ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
  esp_wifi_connect();
}

static void iniciar_wifi(void) {
  ESP_ERROR_CHECK(esp_netif_init());
  ESP_ERROR_CHECK(esp_event_loop_create_default());
  esp_netif_create_default_wifi_sta();

  wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
  ESP_ERROR_CHECK(esp_wifi_init(&cfg));

  ESP_ERROR_CHECK(esp_event_handler_instance_register(
      WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL, NULL));
  ESP_ERROR_CHECK(esp_event_handler_instance_register(
      IP_EVENT, IP_EVENT_STA_GOT_IP, &wifi_event_handler, NULL, NULL));

  wifi_config_t wifi_config = {0};
  copiar_seguro((char *)wifi_config.sta.ssid, sizeof(wifi_config.sta.ssid),
                cfg_red.wifi_ssid);
  copiar_seguro((char *)wifi_config.sta.password,
                sizeof(wifi_config.sta.password), cfg_red.wifi_pass);
  wifi_config.sta.threshold.authmode =
      (strlen((char *)wifi_config.sta.password) > 0) ? WIFI_AUTH_WPA2_PSK
                                                     : WIFI_AUTH_OPEN;

  ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
  ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
  ESP_ERROR_CHECK(esp_wifi_start());
}

static void mqtt_event_handler(void *handler_args, esp_event_base_t base,
                               int32_t event_id, void *event_data) {
  esp_mqtt_event_handle_t event = event_data;
  switch ((esp_mqtt_event_id_t)event_id) {
  case MQTT_EVENT_CONNECTED:
    mqtt_conectado = true;
    ESP_LOGI(TAG, ">>> [MQTT LISTO] Conectado a ThingsBoard (%s) <<<",
             TB_MQTT_URI);
    break;
  case MQTT_EVENT_DISCONNECTED:
    mqtt_conectado = false;
    ESP_LOGW(TAG, "[MQTT] Desconectado de ThingsBoard");
    break;
  case MQTT_EVENT_ERROR:
    ESP_LOGE(TAG, "[MQTT] Error en cliente MQTT");
    if (event && event->error_handle) {
      ESP_LOGE(TAG, "[MQTT] Tipo error: %d", event->error_handle->error_type);
    }
    break;
  default:
    break;
  }
}

static void iniciar_mqtt(void) {
  static char token_local[64];
  xSemaphoreTake(xMutexBD, portMAX_DELAY);
  snprintf(token_local, sizeof(token_local), "%s", cfg_red.tb_token);
  xSemaphoreGive(xMutexBD);

  esp_mqtt_client_config_t mqtt_cfg = {
      .broker.address.uri = TB_MQTT_URI,
      .credentials.username = token_local,
  };
  mqtt_client = esp_mqtt_client_init(&mqtt_cfg);
  if (mqtt_client != NULL) {
    esp_mqtt_client_register_event(mqtt_client, ESP_EVENT_ANY_ID,
                                   mqtt_event_handler, NULL);
    esp_mqtt_client_start(mqtt_client);
  }
}

static void reiniciar_mqtt_con_token(void) {
  if (mqtt_client == NULL) {
    iniciar_mqtt();
    return;
  }
  static char token_local[64];
  xSemaphoreTake(xMutexBD, portMAX_DELAY);
  snprintf(token_local, sizeof(token_local), "%s", cfg_red.tb_token);
  xSemaphoreGive(xMutexBD);

  esp_mqtt_client_config_t mqtt_cfg = {
      .broker.address.uri = TB_MQTT_URI,
      .credentials.username = token_local,
  };
  mqtt_conectado = false;
  esp_mqtt_client_stop(mqtt_client);
  esp_mqtt_set_config(mqtt_client, &mqtt_cfg);
  esp_mqtt_client_start(mqtt_client);
}

// --- 7. CLIENTE HTTPS PARA RESPALDO THINGSBOARD Y DISCORD ---
static void enviar_http_post_json(const char *url, const char *json_payload,
                                  const char *destino) {
  esp_http_client_config_t config = {
      .url = url,
      .method = HTTP_METHOD_POST,
      .timeout_ms = 8000,
      .crt_bundle_attach = esp_crt_bundle_attach,
  };

  esp_http_client_handle_t client = esp_http_client_init(&config);
  if (client == NULL)
    return;

  esp_http_client_set_header(client, "Content-Type", "application/json");
  esp_http_client_set_post_field(client, json_payload, strlen(json_payload));

  esp_err_t err = esp_http_client_perform(client);
  if (err == ESP_OK) {
    int status = esp_http_client_get_status_code(client);
    ESP_LOGI(TAG, "[NUBE -> %s] HTTP %d | Enviado OK", destino, status);
  } else {
    ESP_LOGE(TAG, "[NUBE -> %s] Error de envio: %s", destino,
             esp_err_to_name(err));
  }
  esp_http_client_cleanup(client);
}

// --- 8. SERVIDOR BLE (NIMBLE) BAJO DEMANDA Y APROVISIONAMIENTO ---
static int gatt_cb_estado(uint16_t conn_handle, uint16_t attr_handle,
                          struct ble_gatt_access_ctxt *ctxt, void *arg) {
  char copia[180];
  xSemaphoreTake(xMutexBD, portMAX_DELAY);
  snprintf(copia, sizeof(copia), "%s", estado_ble);
  xSemaphoreGive(xMutexBD);

  int rc = os_mbuf_append(ctxt->om, copia, strlen(copia));
  return (rc == 0) ? 0 : BLE_ATT_ERR_INSUFFICIENT_RES;
}

static int gatt_cb_registrar(uint16_t conn_handle, uint16_t attr_handle,
                             struct ble_gatt_access_ctxt *ctxt, void *arg) {
  if (ctxt->op != BLE_GATT_ACCESS_OP_WRITE_CHR)
    return 0;

  char buf[128] = {0};
  uint16_t len = 0;
  if (ble_hs_mbuf_to_flat(ctxt->om, buf, sizeof(buf) - 1, &len) != 0) {
    return BLE_ATT_ERR_UNLIKELY;
  }
  buf[len] = '\0';

  while (len > 0 && (buf[len - 1] == '\n' || buf[len - 1] == '\r')) {
    buf[--len] = '\0';
  }

  if (len == 0 || buf[0] == '\0') {
    ESP_LOGW(TAG, "[BLE] Llego vacio. En nRF Connect elige tipo TEXT.");
    return 0;
  }

  // Comando 1: Aprovisionamiento Wi-Fi -> "WIFI:SSID,PASS"
  if (strncmp(buf, "WIFI:", 5) == 0) {
    char *datos = buf + 5;
    char *coma = strchr(datos, ',');
    if (coma != NULL) {
      *coma = '\0';
      const char *nuevo_ssid = datos;
      const char *nuevo_pass = coma + 1;
      if (strlen(nuevo_ssid) > 0) {
        xSemaphoreTake(xMutexBD, portMAX_DELAY);
        copiar_seguro(cfg_red.wifi_ssid, sizeof(cfg_red.wifi_ssid), nuevo_ssid);
        copiar_seguro(cfg_red.wifi_pass, sizeof(cfg_red.wifi_pass), nuevo_pass);
        guardar_config_red_nvs();
        snprintf(estado_ble, sizeof(estado_ble),
                 "Wi-Fi actualizado: %s. Reconectando...", cfg_red.wifi_ssid);
        xSemaphoreGive(xMutexBD);

        ESP_LOGI(TAG, "[BLE -> NVS] Nuevo Wi-Fi: %s", cfg_red.wifi_ssid);
        aplicar_wifi_config_y_reconectar();
        return 0;
      }
    }
    ESP_LOGW(TAG, "[BLE] Formato invalido. Usa WIFI:NombreRed,Contrasena");
    return 0;
  }

  // Comando 2: Aprovisionamiento Token ThingsBoard -> "TOKEN:xxxxx"
  if (strncmp(buf, "TOKEN:", 6) == 0) {
    const char *nuevo_token = buf + 6;
    if (strlen(nuevo_token) >= 5) {
      xSemaphoreTake(xMutexBD, portMAX_DELAY);
      copiar_seguro(cfg_red.tb_token, sizeof(cfg_red.tb_token), nuevo_token);
      guardar_config_red_nvs();
      snprintf(estado_ble, sizeof(estado_ble),
               "Token ThingsBoard actualizado en NVS");
      xSemaphoreGive(xMutexBD);

      ESP_LOGI(TAG, "[BLE -> NVS] Token ThingsBoard actualizado");
      reiniciar_mqtt_con_token();
    }
    return 0;
  }

  // Comando 3: Restaurar red por defecto -> "RESET_RED"
  if (strcmp(buf, "RESET_RED") == 0) {
    xSemaphoreTake(xMutexBD, portMAX_DELAY);
    snprintf(cfg_red.wifi_ssid, sizeof(cfg_red.wifi_ssid), "%s",
             DEFAULT_WIFI_SSID);
    snprintf(cfg_red.wifi_pass, sizeof(cfg_red.wifi_pass), "%s",
             DEFAULT_WIFI_PASS);
    snprintf(cfg_red.tb_token, sizeof(cfg_red.tb_token), "%s",
             DEFAULT_TB_ACCESS_TOKEN);
    guardar_config_red_nvs();
    snprintf(estado_ble, sizeof(estado_ble), "Red por defecto restaurada");
    xSemaphoreGive(xMutexBD);
    aplicar_wifi_config_y_reconectar();
    reiniciar_mqtt_con_token();
    return 0;
  }

  xSemaphoreTake(xMutexBD, portMAX_DELAY);

  // Comando 4: Borrar BD plantas -> "BORRAR"
  if (strcmp(buf, "BORRAR") == 0) {
    borrar_bd_nvs();
    snprintf(estado_ble, sizeof(estado_ble),
             "BD NVS borrada. Pasa una etiqueta NFC");
    ESP_LOGW(TAG, "[BLE] Base de datos NVS borrada");
    xSemaphoreGive(xMutexBD);
    return 0;
  }

  // Comando 5: Registrar planta u operador -> "Nombre,Umbral"
  char *coma = strchr(buf, ',');
  if (coma == NULL || ultimo_uid_leido[0] == '\0') {
    ESP_LOGW(
        TAG,
        "[BLE] Escanea NFC y envia Nombre,Umbral (o WIFI:ssid,pass / TOKEN:x)");
    xSemaphoreGive(xMutexBD);
    return 0;
  }

  *coma = '\0';
  const char *nombre_nuevo = buf;
  int umbral_nuevo = atoi(coma + 1);
  if (umbral_nuevo < 0)
    umbral_nuevo = 0;
  if (umbral_nuevo > 100)
    umbral_nuevo = 100;

  int idx = -1;
  for (int i = 0; i < total_registradas; i++) {
    if (strcmp(mis_plantas[i].uid, ultimo_uid_leido) == 0) {
      idx = i;
      break;
    }
  }
  if (idx == -1 && total_registradas < MAX_PLANTAS) {
    idx = total_registradas++;
  }

  if (idx != -1) {
    copiar_seguro(mis_plantas[idx].uid, sizeof(mis_plantas[idx].uid),
                  ultimo_uid_leido);
    copiar_seguro(mis_plantas[idx].nombre, sizeof(mis_plantas[idx].nombre),
                  nombre_nuevo);
    mis_plantas[idx].umbral = umbral_nuevo;
    planta_actual = idx;
    if (umbral_nuevo == 0) {
      snprintf(operador_activo, sizeof(operador_activo), "%s",
               mis_plantas[idx].nombre);
      snprintf(operador_uid_activo, sizeof(operador_uid_activo), "%s",
               mis_plantas[idx].uid);
    }
    guardar_bd_nvs();

    char msg_disc[260];
    snprintf(msg_disc, sizeof(msg_disc),
             "🌱 Registro EPCIS (BLE->NVS): %s (%s) | Umbral: %d%% | Zona: %s",
             mis_plantas[idx].nombre, mis_plantas[idx].uid,
             mis_plantas[idx].umbral, EPCIS_ZONA);
    encolar_evento_epcis_bloqueado("ALTA_PLANTA_BLE", true, msg_disc);

    snprintf(estado_ble, sizeof(estado_ble), "Guardado: %s (Umbral %d%%) [%s]",
             mis_plantas[idx].nombre, mis_plantas[idx].umbral,
             mis_plantas[idx].uid);
    ESP_LOGI(TAG, "[BLE -> NVS] Guardado %s -> %s | Umbral: %d%%",
             mis_plantas[idx].uid, mis_plantas[idx].nombre,
             mis_plantas[idx].umbral);
  }

  xSemaphoreGive(xMutexBD);
  return 0;
}

static const struct ble_gatt_svc_def gatt_svcs[] = {
    {
        .type = BLE_GATT_SVC_TYPE_PRIMARY,
        .uuid = BLE_UUID16_DECLARE(0x00FF),
        .characteristics =
            (struct ble_gatt_chr_def[]){{.uuid = BLE_UUID16_DECLARE(0xFF01),
                                         .access_cb = gatt_cb_estado,
                                         .flags = BLE_GATT_CHR_F_READ},
                                        {.uuid = BLE_UUID16_DECLARE(0xFF02),
                                         .access_cb = gatt_cb_registrar,
                                         .flags = BLE_GATT_CHR_F_WRITE},
                                        {0}},
    },
    {0}};

static void ble_app_advertise(void);

static int ble_gap_event(struct ble_gap_event *event, void *arg) {
  if (event->type == BLE_GAP_EVENT_CONNECT) {
    if (event->connect.status == 0) {
      ble_conectado = true;
      ESP_LOGI(TAG, "[BLE] Cliente conectado");
    } else {
      ble_conectado = false;
      ble_activar_ventana("Reintento conexion");
    }
  } else if (event->type == BLE_GAP_EVENT_DISCONNECT) {
    ble_conectado = false;
    ESP_LOGI(TAG, "[BLE] Cliente desconectado");
    ble_activar_ventana("Desconexion");
  } else if (event->type == BLE_GAP_EVENT_ADV_COMPLETE) {
    ESP_LOGI(TAG, "[BLE] Advertising detenido (modo bajo demanda)");
  }
  return 0;
}

static void ble_app_advertise(void) {
  if (ble_gap_adv_active())
    return;

  struct ble_hs_adv_fields fields = {0};
  fields.flags = BLE_HS_ADV_F_DISC_GEN | BLE_HS_ADV_F_BREDR_UNSUP;
  const char *name = ble_svc_gap_device_name();
  fields.name = (uint8_t *)name;
  fields.name_len = strlen(name);
  fields.name_is_complete = 1;
  ble_gap_adv_set_fields(&fields);

  struct ble_gap_adv_params adv_params = {0};
  adv_params.conn_mode = BLE_GAP_CONN_MODE_UND;
  adv_params.disc_mode = BLE_GAP_DISC_MODE_GEN;
  ble_gap_adv_start(ble_addr_type, NULL, BLE_HS_FOREVER, &adv_params,
                    ble_gap_event, NULL);
}

static void ble_activar_ventana(const char *motivo) {
  if (!ble_listo)
    return;
  ble_adv_expira_us = esp_timer_get_time() + BLE_VENTANA_ADV_US;
  if (!ble_conectado && !ble_gap_adv_active()) {
    ble_app_advertise();
    ESP_LOGI(TAG,
             ">>> [BLE ACTIVO 90s] (%s) Busca 'Invernadero-C6' en nRF Connect",
             motivo);
  }
}

static void ble_verificar_ventana(void) {
  if (!ble_listo || ble_conectado)
    return;
  if (ble_gap_adv_active() && esp_timer_get_time() > ble_adv_expira_us) {
    ble_gap_adv_stop();
    ESP_LOGI(TAG, "[BLE] Ventana expirada -> BLE en reposo (pulsa BOOT para "
                  "reactivar)");
  }
}

static void ble_app_on_sync(void) {
  ble_hs_id_infer_auto(0, &ble_addr_type);
  ble_listo = true;
  ble_activar_ventana("Inicio");
}

static void ble_host_task(void *param) {
  nimble_port_run();
  nimble_port_freertos_deinit();
}

// --- 9. TAREA FREERTOS 1: LECTOR NFC (PN532) ---
static void vTaskNFCReader(void *pvParameters) {
  while (!pn532_iniciar()) {
    ESP_LOGE(TAG, "Buscando PN532 en I2C (SDA=GPIO6, SCL=GPIO7)...");
    vTaskDelay(pdMS_TO_TICKS(2000));
  }
  ESP_LOGI(TAG, ">>> [PN532 LISTO] Acerca cualquier etiqueta NFC <<<");

  char uid_leido[24];
  while (1) {
    if (pn532_leer_uid(uid_leido, sizeof(uid_leido))) {
      xSemaphoreTake(xMutexBD, portMAX_DELAY);

      snprintf(ultimo_uid_leido, sizeof(ultimo_uid_leido), "%s", uid_leido);

      int encontrado = -1;
      for (int i = 0; i < total_registradas; i++) {
        if (strcmp(mis_plantas[i].uid, uid_leido) == 0) {
          encontrado = i;
          break;
        }
      }

      if (encontrado != -1) {
        planta_actual = encontrado;
        Planta p = mis_plantas[planta_actual];
        char msg_disc[260];

        if (p.umbral == 0) {
          snprintf(operador_activo, sizeof(operador_activo), "%s", p.nombre);
          snprintf(operador_uid_activo, sizeof(operador_uid_activo), "%s",
                   p.uid);
          snprintf(msg_disc, sizeof(msg_disc),
                   "🛠️ EPCIS Mantenimiento: Operador %s (%s) bloqueo la bomba "
                   "en %s.",
                   p.nombre, p.uid, EPCIS_ZONA);
          encolar_evento_epcis_bloqueado("MODO_MANTENIMIENTO", true, msg_disc);
        } else {
          snprintf(msg_disc, sizeof(msg_disc),
                   "🏷️ EPCIS Cambio de Cultivo: %s (%s) | Umbral: %d%% | "
                   "Humedad actual: %d%% | Operador: %s",
                   p.nombre, p.uid, p.umbral, humedad_actual, operador_activo);
          encolar_evento_epcis_bloqueado("CAMBIO_PERFIL_NFC", true, msg_disc);
        }
        ESP_LOGI(TAG, "[NFC] Perfil activo: %s (%s) | Umbral: %d%%", p.nombre,
                 p.uid, p.umbral);
      } else {
        planta_actual = -1;
        snprintf(estado_ble, sizeof(estado_ble),
                 "NUEVA TAG: %s | Envia Nombre,Umbral en FF02", uid_leido);
        ESP_LOGW(TAG,
                 "[NFC NO REGISTRADA] UID: %s -> Envia Nombre,Umbral por BLE "
                 "(0xFF02)",
                 uid_leido);
        xSemaphoreGive(xMutexBD);
        ble_activar_ventana("Tag NFC nueva");
        vTaskDelay(pdMS_TO_TICKS(2000));
        continue;
      }

      xSemaphoreGive(xMutexBD);
      vTaskDelay(pdMS_TO_TICKS(2000));
    }
    vTaskDelay(pdMS_TO_TICKS(150));
  }
}

// --- 10. TAREA FREERTOS 2: SENSOR DE SUELO, BOMBA SEGURA Y BOTON BLE ---
static void vTaskControlLogic(void *pvParameters) {
  adc_oneshot_unit_handle_t adc_handle;
  adc_oneshot_unit_init_cfg_t init_cfg = {.unit_id = ADC_UNIT_1};
  ESP_ERROR_CHECK(adc_oneshot_new_unit(&init_cfg, &adc_handle));

  adc_oneshot_chan_cfg_t chan_cfg = {
      .bitwidth = ADC_BITWIDTH_DEFAULT,
      .atten = ADC_ATTEN_DB_12,
  };
  ESP_ERROR_CHECK(
      adc_oneshot_config_channel(adc_handle, SENSOR_SUELO_CHAN, &chan_cfg));

  bool bomba_anterior = false;
  int64_t inicio_riego_ms = 0;
  int64_t bloqueo_hasta_ms = 0;
  int boton_anterior = 1;

  while (1) {
    // Verificar boton fisico BOOT (GPIO 9) para reactivar BLE bajo demanda
    int boton_actual = gpio_get_level(BOTON_BLE_PIN);
    if (boton_anterior == 1 && boton_actual == 0) {
      ble_activar_ventana("Boton BOOT");
    }
    boton_anterior = boton_actual;
    ble_verificar_ventana();

    // Promediar MUESTRAS_ADC lecturas para reducir ruido del sensor resistivo
    int suma_adc = 0;
    int lecturas_validas = 0;
    for (int i = 0; i < MUESTRAS_ADC; i++) {
      int muestra = 0;
      if (adc_oneshot_read(adc_handle, SENSOR_SUELO_CHAN, &muestra) == ESP_OK) {
        suma_adc += muestra;
        lecturas_validas++;
      }
      vTaskDelay(pdMS_TO_TICKS(10));
    }

    int lectura_adc =
        (lecturas_validas > 0) ? (suma_adc / lecturas_validas) : ADC_SUELO_SECO;
    int humedad = (ADC_SUELO_SECO - lectura_adc) * 100 /
                  (ADC_SUELO_SECO - ADC_SUELO_MOJADO);
    if (humedad < 0)
      humedad = 0;
    if (humedad > 100)
      humedad = 100;

    int64_t ahora_ms = esp_timer_get_time() / 1000LL;

    xSemaphoreTake(xMutexBD, portMAX_DELAY);
    humedad_actual = humedad;

    if (planta_actual == -1) {
      bomba_encendida = false;
      bomba_anterior = false;
      inicio_riego_ms = 0;
      gpio_set_level(RELE_BOMBA_PIN, 1);
      if (ultimo_uid_leido[0] == '\0') {
        snprintf(estado_ble, sizeof(estado_ble),
                 "Sin planta | Hum:%d%% (ADC:%d) | Pasa NFC", humedad,
                 lectura_adc);
      }
      ESP_LOGI(TAG, "Humedad: %d%% (ADC:%d) | [Esperando etiqueta NFC]",
               humedad, lectura_adc);
    } else {
      Planta p = mis_plantas[planta_actual];
      bool encender = bomba_anterior;
      bool timeout_disparado = false;

      if (p.umbral == 0) {
        // Modo Mantenimiento
        encender = false;
      } else if (ahora_ms < bloqueo_hasta_ms) {
        // En espera de seguridad tras timeout
        encender = false;
      } else {
        int umbral_apagado = p.umbral + HISTERESIS_RIEGO;
        if (umbral_apagado > 100)
          umbral_apagado = 100;

        if (!bomba_anterior && humedad < p.umbral) {
          encender = true;
          inicio_riego_ms = ahora_ms;
        } else if (bomba_anterior) {
          if (humedad >= umbral_apagado) {
            encender = false;
          } else if ((ahora_ms - inicio_riego_ms) >= MAX_RIEGO_MS) {
            encender = false;
            timeout_disparado = true;
            bloqueo_hasta_ms = ahora_ms + COOLDOWN_RIEGO_MS;
          }
        }
      }

      const char *estado_txt =
          (p.umbral == 0)
              ? "BLOQUEADA (MANTTO)"
              : ((ahora_ms < bloqueo_hasta_ms)
                     ? "BLOQUEADA (TIMEOUT)"
                     : (encender ? "ENCENDIDA" : "APAGADA"));

      bomba_encendida = encender;
      gpio_set_level(RELE_BOMBA_PIN, encender ? 0 : 1);

      if (encender != bomba_anterior) {
        char msg_disc[260];
        if (encender) {
          snprintf(msg_disc, sizeof(msg_disc),
                   "🚨 ALERTA RIEGO ACTIVADO: %s (%s) | Humedad: %d%% (Umbral: "
                   "%d%%). Bomba ENCENDIDA.",
                   p.nombre, p.uid, humedad, p.umbral);
          encolar_evento_epcis_bloqueado("RIEGO_ACTIVADO", true, msg_disc);
        } else if (timeout_disparado) {
          snprintf(msg_disc, sizeof(msg_disc),
                   "⚠️ PROTECCION RIEGO: %s (%s) excedio %d s con Humedad %d%%. "
                   "Revisa sonda o tanque de agua.",
                   p.nombre, p.uid, (int)(MAX_RIEGO_MS / 1000), humedad);
          encolar_evento_epcis_bloqueado("RIEGO_TIMEOUT", true, msg_disc);
        } else {
          snprintf(msg_disc, sizeof(msg_disc),
                   "✅ RIEGO COMPLETADO: %s (%s) | Humedad alcanzada: %d%%. "
                   "Bomba APAGADA.",
                   p.nombre, p.uid, humedad);
          encolar_evento_epcis_bloqueado("RIEGO_DETENIDO", true, msg_disc);
        }
        bomba_anterior = encender;
      }

      snprintf(estado_ble, sizeof(estado_ble),
               "%s | Hum:%d%% | Umbral:%d%% | Bomba:%s", p.nombre, humedad,
               p.umbral, estado_txt);
      ESP_LOGI(TAG,
               "Planta: %s | Hum: %d%% (ADC:%d) | Umbral: %d%% | Bomba: %s",
               p.nombre, humedad, lectura_adc, p.umbral, estado_txt);
    }

    xSemaphoreGive(xMutexBD);
    vTaskDelay(pdMS_TO_TICKS(2400));
  }
}

// --- 11. TAREA FREERTOS 3: TELEMETRIA MQTT + DISCORD HTTPS (COLA EPCIS) ---
static void json_escapar(const char *src, char *dst, size_t dst_size) {
  if (dst_size == 0)
    return;
  size_t j = 0;
  for (size_t i = 0; src && src[i] != '\0' && j + 2 < dst_size; i++) {
    unsigned char c = (unsigned char)src[i];
    if (c == '"' || c == '\\') {
      dst[j++] = '\\';
      dst[j++] = (char)c;
    } else if (c == '\n') {
      dst[j++] = '\\';
      dst[j++] = 'n';
    } else if (c == '\r') {
      dst[j++] = '\\';
      dst[j++] = 'r';
    } else if (c < 0x20) {
      dst[j++] = ' ';
    } else {
      dst[j++] = (char)c;
    }
  }
  dst[j] = '\0';
}

static void enviar_evento_a_nube(const EventoEPCIS *ev) {
  char planta_esc[64], uid_esc[32], op_esc[64], op_uid_esc[32], ev_esc[40];
  json_escapar(ev->planta, planta_esc, sizeof(planta_esc));
  json_escapar(ev->uid, uid_esc, sizeof(uid_esc));
  json_escapar(ev->operador, op_esc, sizeof(op_esc));
  json_escapar(ev->operador_uid, op_uid_esc, sizeof(op_uid_esc));
  json_escapar(ev->evento, ev_esc, sizeof(ev_esc));

  const char *est_b =
      ev->mantto ? "MANTENIMIENTO" : (ev->bomba ? "ENCENDIDA" : "APAGADA");

  char values_json[512];
  snprintf(
      values_json, sizeof(values_json),
      "{\"planta\":\"%s\",\"uid\":\"%s\",\"humedad\":%d,\"umbral\":%d,"
      "\"bomba\":%d,\"estado_bomba\":\"%s\",\"modo_mantto\":%d,"
      "\"evento\":\"%s\",\"zona\":\"%s\",\"gateway\":\"%s\","
      "\"operador\":\"%s\",\"operador_uid\":\"%s\"}",
      planta_esc, uid_esc, ev->humedad, ev->umbral, ev->bomba ? 1 : 0, est_b,
      ev->mantto ? 1 : 0, ev_esc, EPCIS_ZONA, EPCIS_GATEWAY_ID, op_esc,
      op_uid_esc);

  char payload_tb[576];
  if (ev->ts_ms > 0) {
    snprintf(payload_tb, sizeof(payload_tb), "{\"ts\":%lld,\"values\":%s}",
             (long long)ev->ts_ms, values_json);
  } else {
    snprintf(payload_tb, sizeof(payload_tb), "%s", values_json);
  }

  if (mqtt_conectado && mqtt_client != NULL) {
    int msg_id = esp_mqtt_client_publish(mqtt_client, TB_MQTT_TOPIC, payload_tb,
                                         0, 1, 0);
    ESP_LOGI(TAG, "[NUBE -> ThingsBoard MQTT] msg_id=%d | Evento=%s", msg_id,
             ev->evento);
  } else {
    // Respaldo HTTPS mientras MQTT conecta
    char tb_url[140];
    xSemaphoreTake(xMutexBD, portMAX_DELAY);
    snprintf(tb_url, sizeof(tb_url),
             "https://thingsboard.cloud/api/v1/%s/telemetry", cfg_red.tb_token);
    xSemaphoreGive(xMutexBD);
    enviar_http_post_json(tb_url, payload_tb, "ThingsBoard-HTTPS");
  }

  // Enviar alerta a Discord por HTTPS REST si corresponde
  if (ev->enviar_discord && strlen(DEFAULT_DISCORD_WEBHOOK_URL) > 10) {
    char disc_esc[340];
    char payload_disc[380];
    json_escapar(ev->alerta_discord, disc_esc, sizeof(disc_esc));
    snprintf(payload_disc, sizeof(payload_disc), "{\"content\":\"%s\"}",
             disc_esc);
    enviar_http_post_json(DEFAULT_DISCORD_WEBHOOK_URL, payload_disc, "Discord");
  }
}

static void vTaskNube(void *pvParameters) {
  EventoEPCIS ev;

  while (1) {
    // Espera evento en la cola o despierta cada 5 s para telemetria periodica
    BaseType_t recibido =
        xQueueReceive(xQueueEventos, &ev, pdMS_TO_TICKS(5000));

    if (!wifi_conectado) {
      continue;
    }

    if (recibido == pdTRUE) {
      enviar_evento_a_nube(&ev);
    } else {
      // Latido periodico de telemetria
      xSemaphoreTake(xMutexBD, portMAX_DELAY);
      EventoEPCIS hb = {0};
      snprintf(hb.evento, sizeof(hb.evento), "TELEMETRIA");
      if (planta_actual != -1) {
        snprintf(hb.planta, sizeof(hb.planta), "%s",
                 mis_plantas[planta_actual].nombre);
        snprintf(hb.uid, sizeof(hb.uid), "%s", mis_plantas[planta_actual].uid);
        hb.umbral = mis_plantas[planta_actual].umbral;
        hb.mantto = (hb.umbral == 0);
      } else {
        snprintf(hb.planta, sizeof(hb.planta), "Sin_Planta");
        snprintf(hb.uid, sizeof(hb.uid), "N/A");
      }
      snprintf(hb.operador, sizeof(hb.operador), "%s", operador_activo);
      snprintf(hb.operador_uid, sizeof(hb.operador_uid), "%s",
               operador_uid_activo);
      hb.humedad = humedad_actual;
      hb.bomba = bomba_encendida;
      hb.ts_ms = obtener_epoch_ms();
      hb.enviar_discord = false;
      xSemaphoreGive(xMutexBD);

      enviar_evento_a_nube(&hb);
    }
  }
}

// --- 12. FUNCION PRINCIPAL ---
void app_main(void) {
  esp_err_t ret = nvs_flash_init();
  if (ret == ESP_ERR_NVS_NO_FREE_PAGES ||
      ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
    ESP_ERROR_CHECK(nvs_flash_erase());
    ret = nvs_flash_init();
  }
  ESP_ERROR_CHECK(ret);

  xMutexBD = xSemaphoreCreateMutex();
  xQueueEventos = xQueueCreate(12, sizeof(EventoEPCIS));

  cargar_config_red_nvs();
  cargar_bd_nvs();

  // Configurar relevador en Open-Drain (inicia apagado)
  gpio_reset_pin(RELE_BOMBA_PIN);
  gpio_set_level(RELE_BOMBA_PIN, 1);
  gpio_set_direction(RELE_BOMBA_PIN, GPIO_MODE_OUTPUT_OD);
  gpio_pullup_dis(RELE_BOMBA_PIN);

  // Configurar boton BOOT (GPIO 9) para reactivar BLE bajo demanda
  gpio_reset_pin(BOTON_BLE_PIN);
  gpio_set_direction(BOTON_BLE_PIN, GPIO_MODE_INPUT);
  gpio_pullup_en(BOTON_BLE_PIN);

  // Configurar bus I2C moderno (driver/i2c_master.h) para PN532
  i2c_master_bus_config_t bus_cfg = {
      .i2c_port = I2C_NUM_0,
      .sda_io_num = I2C_SDA_PIN,
      .scl_io_num = I2C_SCL_PIN,
      .clk_source = I2C_CLK_SRC_DEFAULT,
      .glitch_ignore_cnt = 7,
      .flags.enable_internal_pullup = true,
  };
  i2c_master_bus_handle_t i2c_bus = NULL;
  ESP_ERROR_CHECK(i2c_new_master_bus(&bus_cfg, &i2c_bus));

  i2c_device_config_t dev_cfg = {
      .dev_addr_length = I2C_ADDR_BIT_LEN_7,
      .device_address = PN532_ADDR,
      .scl_speed_hz = 100000,
  };
  ESP_ERROR_CHECK(i2c_master_bus_add_device(i2c_bus, &dev_cfg, &pn532_dev));

  // Iniciar Wi-Fi (esp_netif) y BLE (NimBLE) en coexistencia
  iniciar_wifi();

  ESP_ERROR_CHECK(nimble_port_init());
  ble_svc_gap_init();
  ble_svc_gatt_init();
  ble_gatts_count_cfg(gatt_svcs);
  ble_gatts_add_svcs(gatt_svcs);
  ble_svc_gap_device_name_set("Invernadero-C6");
  ble_hs_cfg.sync_cb = ble_app_on_sync;
  nimble_port_freertos_init(ble_host_task);

  // Tareas concurrentes en FreeRTOS (8192 bytes para la tarea de nube)
  xTaskCreate(vTaskNFCReader, "Tarea_NFC", 4096, NULL, 6, NULL);
  xTaskCreate(vTaskControlLogic, "Tarea_Control", 4096, NULL, 5, NULL);
  xTaskCreate(vTaskNube, "Tarea_Nube", 8192, NULL, 4, NULL);
}

// =========================================================================
// DRIVER I2C (driver/i2c_master.h) PARA EL PN532
// =========================================================================
static bool pn532_esperar_listo(int timeout_ms) {
  uint8_t status = 0;
  for (int t = 0; t < timeout_ms; t += 15) {
    if (i2c_master_receive(pn532_dev, &status, 1, 30) == ESP_OK) {
      if (status == 0x01)
        return true;
    }
    vTaskDelay(pdMS_TO_TICKS(15));
  }
  return false;
}

static bool pn532_enviar_comando(const uint8_t *cmd, size_t len) {
  const uint8_t ack[] = {0x00, 0x00, 0xFF, 0x00, 0xFF, 0x00};
  uint8_t rx[7] = {0};
  if (i2c_master_transmit(pn532_dev, cmd, len, 100) != ESP_OK)
    return false;
  if (!pn532_esperar_listo(150))
    return false;
  if (i2c_master_receive(pn532_dev, rx, sizeof(rx), 100) != ESP_OK)
    return false;
  return (memcmp(&rx[1], ack, 6) == 0);
}

static bool pn532_iniciar(void) {
  const uint8_t sam_cmd[] = {0x00, 0x00, 0xFF, 0x05, 0xFB, 0xD4,
                             0x14, 0x01, 0x14, 0x01, 0x02, 0x00};
  uint8_t rx[10] = {0};
  uint8_t wakeup = 0x00;
  i2c_master_transmit(pn532_dev, &wakeup, 1, 50);
  vTaskDelay(pdMS_TO_TICKS(50));
  if (!pn532_enviar_comando(sam_cmd, sizeof(sam_cmd)))
    return false;
  if (!pn532_esperar_listo(200))
    return false;
  if (i2c_master_receive(pn532_dev, rx, sizeof(rx), 100) != ESP_OK)
    return false;
  return (rx[6] == 0xD5 && rx[7] == 0x15);
}

static bool pn532_leer_uid(char *uid_texto, size_t max_len) {
  const uint8_t list_cmd[] = {0x00, 0x00, 0xFF, 0x04, 0xFC, 0xD4,
                              0x4A, 0x01, 0x00, 0xE1, 0x00};
  uint8_t rx[24] = {0};
  if (!pn532_enviar_comando(list_cmd, sizeof(list_cmd)))
    return false;
  if (!pn532_esperar_listo(350))
    return false;
  if (i2c_master_receive(pn532_dev, rx, 22, 100) != ESP_OK)
    return false;

  if (rx[6] == 0xD5 && rx[7] == 0x4B && rx[8] >= 1) {
    uint8_t len = rx[13];
    if (len > 7)
      len = 7;
    size_t pos = 0;
    uid_texto[0] = '\0';
    for (int i = 0; i < len && pos < max_len; i++) {
      int escrito = snprintf(uid_texto + pos, max_len - pos, "%02X%s",
                             rx[14 + i], (i < len - 1) ? ":" : "");
      if (escrito > 0) {
        pos += (size_t)escrito;
      }
    }
    return true;
  }
  return false;
}
