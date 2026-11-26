#include "driver/gpio.h"
#include "driver/i2c.h"
#include "esp_adc/adc_oneshot.h"
#include "esp_log.h"
#include "freertos/FreeRTOS.h"
#include "freertos/semphr.h"
#include "freertos/task.h"
#include "nvs.h"
#include "nvs_flash.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>


// Wi-Fi, Red (esp_netif) y Cliente HTTP/HTTPS
#include "esp_crt_bundle.h"
#include "esp_event.h"
#include "esp_http_client.h"
#include "esp_netif.h"
#include "esp_wifi.h"


// Bluetooth Low Energy (NimBLE)
#include "host/ble_hs.h"
#include "nimble/nimble_port.h"
#include "nimble/nimble_port_freertos.h"
#include "services/gap/ble_svc_gap.h"
#include "services/gatt/ble_svc_gatt.h"


// =========================================================================
// 1. CREDENCIALES (EDITA SOLO ESTAS 4 LINEAS)
// =========================================================================
#define WIFI_SSID "ARRIS-5472"
#define WIFI_PASS "6FE7AB9930D613A3"
#define TB_ACCESS_TOKEN "hESbkGjKbSBoSjuri5om"
#define DISCORD_WEBHOOK_URL                                                    \
  "https://discordapp.com/api/webhooks/1575652196274667545/"                   \
  "HZHbynhgjNQncOSDPbZ3FCFb6QJbYf1KXLACxYql0sxhcx6ActCliGHZ-x0ojusws_8W" // Pega
                                                                         // aqui
                                                                         // la
                                                                         // URL
                                                                         // de
                                                                         // tu
                                                                         // Webhook
                                                                         // de
                                                                         // Discord
                                                                         // (o
                                                                         // dejalo
                                                                         // vacio
                                                                         // "")

// --- 2. PINES DEL ESP32-C6 ---
#define I2C_SDA_PIN 6                   // GPIO 6  -> SDA del PN532
#define I2C_SCL_PIN 7                   // GPIO 7  -> SCL del PN532
#define PN532_ADDR 0x24                 // Direccion I2C del lector NFC
#define SENSOR_SUELO_CHAN ADC_CHANNEL_2 // GPIO 2  -> AO del sensor de humedad
#define RELE_BOMBA_PIN                                                         \
  GPIO_NUM_18 // GPIO 18 -> Diodos 1N4007 -> IN del relevador
#define MAX_PLANTAS 10

static const char *TAG = "INVERNADERO_IOT";

// --- 3. BASE DE DATOS LOCAL (NVS) Y ESTADO COMPARTIDO ---
typedef struct {
  char uid[20];
  char nombre[30];
  int umbral; // 1-100 = Humedad minima | 0 = Modo Mantenimiento
} Planta;

static Planta mis_plantas[MAX_PLANTAS];
static int total_registradas = 0;
static int planta_actual = -1;
static char ultimo_uid_leido[20] = "";
static char estado_ble[160] = "Iniciando invernadero... Pasa una etiqueta NFC";

// Variables para sincronizar telemetria y alertas con la nube
static int humedad_actual = 0;
static bool bomba_encendida = false;
static bool wifi_conectado = false;
static bool alerta_pendiente = false;
static char ultimo_evento[40] = "TELEMETRIA";
static char texto_alerta_discord[260] = "";

static SemaphoreHandle_t xMutexBD;
static uint8_t ble_addr_type;

// --- 4. PERSISTENCIA EN MEMORIA FLASH (NVS) ---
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

// --- 5. CONEXION WI-FI Y DHCP (esp_netif) ---
static void wifi_event_handler(void *arg, esp_event_base_t event_base,
                               int32_t event_id, void *event_data) {
  if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
    esp_wifi_connect();
  } else if (event_base == WIFI_EVENT &&
             event_id == WIFI_EVENT_STA_DISCONNECTED) {
    wifi_conectado = false;
    ESP_LOGW(TAG, "[WI-FI] Desconectado, reintentando...");
    esp_wifi_connect();
  } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
    ip_event_got_ip_t *event = (ip_event_got_ip_t *)event_data;
    wifi_conectado = true;
    ESP_LOGI(TAG, ">>> [WI-FI LISTO] IP asignada por DHCP: " IPSTR " <<<",
             IP2STR(&event->ip_info.ip));
  }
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
  strncpy((char *)wifi_config.sta.ssid, WIFI_SSID,
          sizeof(wifi_config.sta.ssid) - 1);
  strncpy((char *)wifi_config.sta.password, WIFI_PASS,
          sizeof(wifi_config.sta.password) - 1);
  wifi_config.sta.threshold.authmode = WIFI_AUTH_WPA2_PSK;

  ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
  ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
  ESP_ERROR_CHECK(esp_wifi_start());
}

// --- 6. CLIENTE HTTPS PARA THINGSBOARD CLOUD Y DISCORD ---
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

// --- 7. SERVIDOR BLE (NIMBLE) ---
static int gatt_cb_estado(uint16_t conn_handle, uint16_t attr_handle,
                          struct ble_gatt_access_ctxt *ctxt, void *arg) {
  char copia[160];
  xSemaphoreTake(xMutexBD, portMAX_DELAY);
  strncpy(copia, estado_ble, sizeof(copia));
  copia[sizeof(copia) - 1] = '\0';
  xSemaphoreGive(xMutexBD);

  int rc = os_mbuf_append(ctxt->om, copia, strlen(copia));
  return (rc == 0) ? 0 : BLE_ATT_ERR_INSUFFICIENT_RES;
}

static int gatt_cb_registrar(uint16_t conn_handle, uint16_t attr_handle,
                             struct ble_gatt_access_ctxt *ctxt, void *arg) {
  if (ctxt->op != BLE_GATT_ACCESS_OP_WRITE_CHR)
    return 0;

  char buf[64] = {0};
  uint16_t len = 0;
  if (ble_hs_mbuf_to_flat(ctxt->om, buf, sizeof(buf) - 1, &len) != 0) {
    return BLE_ATT_ERR_UNLIKELY;
  }
  buf[len] = '\0';

  while (len > 0 && (buf[len - 1] == '\n' || buf[len - 1] == '\r')) {
    buf[--len] = '\0';
  }

  xSemaphoreTake(xMutexBD, portMAX_DELAY);

  if (len == 0 || buf[0] == '\0') {
    ESP_LOGW(TAG, "[BLE] Llego vacio. En nRF Connect elige tipo TEXT.");
    xSemaphoreGive(xMutexBD);
    return 0;
  }

  if (strcmp(buf, "BORRAR") == 0) {
    borrar_bd_nvs();
    snprintf(estado_ble, sizeof(estado_ble),
             "BD NVS borrada. Pasa una etiqueta NFC");
    ESP_LOGW(TAG, "[BLE] Base de datos NVS borrada");
    xSemaphoreGive(xMutexBD);
    return 0;
  }

  char *coma = strchr(buf, ',');
  if (coma == NULL || ultimo_uid_leido[0] == '\0') {
    ESP_LOGW(
        TAG,
        "[BLE] Escanea una etiqueta y envia Nombre,Umbral (ej. Tomate,45)");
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
    strncpy(mis_plantas[idx].uid, ultimo_uid_leido,
            sizeof(mis_plantas[idx].uid) - 1);
    mis_plantas[idx].uid[sizeof(mis_plantas[idx].uid) - 1] = '\0';
    strncpy(mis_plantas[idx].nombre, nombre_nuevo,
            sizeof(mis_plantas[idx].nombre) - 1);
    mis_plantas[idx].nombre[sizeof(mis_plantas[idx].nombre) - 1] = '\0';
    mis_plantas[idx].umbral = umbral_nuevo;
    planta_actual = idx;
    guardar_bd_nvs();

    strncpy(ultimo_evento, "ALTA_PLANTA_BLE", sizeof(ultimo_evento) - 1);
    snprintf(texto_alerta_discord, sizeof(texto_alerta_discord),
             "🌱 **Registro EPCIS (BLE -> NVS):** %s (`%s`) | Umbral "
             "configurado: **%d%%** | Zona: Invernadero_Zona_1",
             mis_plantas[idx].nombre, mis_plantas[idx].uid,
             mis_plantas[idx].umbral);
    alerta_pendiente = true;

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
    if (event->connect.status != 0)
      ble_app_advertise();
  } else if (event->type == BLE_GAP_EVENT_DISCONNECT ||
             event->type == BLE_GAP_EVENT_ADV_COMPLETE) {
    ble_app_advertise();
  }
  return 0;
}

static void ble_app_advertise(void) {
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

static void ble_app_on_sync(void) {
  ble_hs_id_infer_auto(0, &ble_addr_type);
  ble_app_advertise();
  ESP_LOGI(TAG, ">>> [BLE LISTO] Busca 'Invernadero-C6' en nRF Connect <<<");
}

static void ble_host_task(void *param) {
  nimble_port_run();
  nimble_port_freertos_deinit();
}

static bool pn532_iniciar(void);
static bool pn532_leer_uid(char *uid_texto);

// --- 8. TAREA FREERTOS 1: LECTOR NFC ---
static void vTaskNFCReader(void *pvParameters) {
  while (!pn532_iniciar()) {
    ESP_LOGE(TAG, "Buscando PN532 en I2C (SDA=GPIO6, SCL=GPIO7)...");
    vTaskDelay(pdMS_TO_TICKS(2000));
  }
  ESP_LOGI(TAG, ">>> [PN532 LISTO] Acerca cualquier etiqueta NFC <<<");

  char uid_leido[20];
  while (1) {
    if (pn532_leer_uid(uid_leido)) {
      xSemaphoreTake(xMutexBD, portMAX_DELAY);

      strncpy(ultimo_uid_leido, uid_leido, sizeof(ultimo_uid_leido) - 1);
      ultimo_uid_leido[sizeof(ultimo_uid_leido) - 1] = '\0';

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
        if (p.umbral == 0) {
          strncpy(ultimo_evento, "MODO_MANTENIMIENTO",
                  sizeof(ultimo_evento) - 1);
          snprintf(texto_alerta_discord, sizeof(texto_alerta_discord),
                   "🛠️ **EPCIS Mantenimiento:** Operador **%s** (`%s`) bloqueo "
                   "la bomba en Invernadero_Zona_1.",
                   p.nombre, p.uid);
        } else {
          strncpy(ultimo_evento, "CAMBIO_PERFIL_NFC",
                  sizeof(ultimo_evento) - 1);
          snprintf(texto_alerta_discord, sizeof(texto_alerta_discord),
                   "🏷️ **EPCIS Cambio de Cultivo:** **%s** (`%s`) | Nuevo "
                   "umbral: **%d%%** | Humedad actual: **%d%%**",
                   p.nombre, p.uid, p.umbral, humedad_actual);
        }
        alerta_pendiente = true;
        ESP_LOGI(TAG, "[NFC] Perfil activo: %s (%s) | Umbral: %d%%", p.nombre,
                 p.uid, p.umbral);
      } else {
        planta_actual = -1;
        snprintf(estado_ble, sizeof(estado_ble),
                 "NUEVA TAG: %s | Envia Nombre,Umbral en FF02", uid_leido);
        ESP_LOGW(TAG,
                 "[NFC NO REGISTRADA] UID: %s -> Enviale Nombre,Umbral por BLE "
                 "(0xFF02)",
                 uid_leido);
      }

      xSemaphoreGive(xMutexBD);
      vTaskDelay(pdMS_TO_TICKS(2000));
    }
    vTaskDelay(pdMS_TO_TICKS(150));
  }
}

// --- 9. TAREA FREERTOS 2: SENSOR DE HUMEDAD Y BOMBA ---
static void vTaskControlLogic(void *pvParameters) {
  adc_oneshot_unit_handle_t adc_handle;
  adc_oneshot_unit_init_cfg_t init_cfg = {.unit_id = ADC_UNIT_1};
  adc_oneshot_new_unit(&init_cfg, &adc_handle);

  adc_oneshot_chan_cfg_t chan_cfg = {
      .bitwidth = ADC_BITWIDTH_DEFAULT,
      .atten = ADC_ATTEN_DB_12,
  };
  adc_oneshot_config_channel(adc_handle, SENSOR_SUELO_CHAN, &chan_cfg);

  bool bomba_anterior = false;

  while (1) {
    int lectura_adc = 0;
    adc_oneshot_read(adc_handle, SENSOR_SUELO_CHAN, &lectura_adc);

    int humedad = (4095 - lectura_adc) * 100 / (4095 - 1200);
    if (humedad < 0)
      humedad = 0;
    if (humedad > 100)
      humedad = 100;

    xSemaphoreTake(xMutexBD, portMAX_DELAY);
    humedad_actual = humedad;

    if (planta_actual == -1) {
      bomba_encendida = false;
      gpio_set_level(RELE_BOMBA_PIN, 1);
      if (ultimo_uid_leido[0] == '\0') {
        snprintf(estado_ble, sizeof(estado_ble),
                 "Sin planta activa | Humedad: %d%% | Pasa NFC", humedad);
      }
      ESP_LOGI(TAG, "Humedad: %d%% | [Esperando etiqueta NFC]", humedad);
    } else {
      Planta p = mis_plantas[planta_actual];
      bool encender = (p.umbral > 0 && humedad < p.umbral);
      const char *estado_txt = (p.umbral == 0)
                                   ? "BLOQUEADA (MANTTO)"
                                   : (encender ? "ENCENDIDA" : "APAGADA");

      bomba_encendida = encender;
      gpio_set_level(RELE_BOMBA_PIN, encender ? 0 : 1);

      // Detectar cambio de estado de bomba para disparar alerta en Discord y
      // evento EPCIS
      if (encender != bomba_anterior) {
        if (encender) {
          strncpy(ultimo_evento, "RIEGO_ACTIVADO", sizeof(ultimo_evento) - 1);
          snprintf(texto_alerta_discord, sizeof(texto_alerta_discord),
                   "🚨 **ALERTA RIEGO ACTIVADO:** **%s** (`%s`) | Humedad "
                   "critica: **%d%%** (Umbral: %d%%). Bomba ENCENDIDA.",
                   p.nombre, p.uid, humedad, p.umbral);
        } else {
          strncpy(ultimo_evento, "RIEGO_DETENIDO", sizeof(ultimo_evento) - 1);
          snprintf(texto_alerta_discord, sizeof(texto_alerta_discord),
                   "✅ **RIEGO COMPLETADO:** **%s** (`%s`) | Humedad: "
                   "**%d%%**. Bomba APAGADA.",
                   p.nombre, p.uid, humedad);
        }
        alerta_pendiente = true;
        bomba_anterior = encender;
      }

      snprintf(estado_ble, sizeof(estado_ble),
               "%s | Hum:%d%% | Umbral:%d%% | Bomba:%s", p.nombre, humedad,
               p.umbral, estado_txt);
      ESP_LOGI(TAG, "Planta: %s | Hum: %d%% | Umbral: %d%% | Bomba: %s",
               p.nombre, humedad, p.umbral, estado_txt);
    }

    xSemaphoreGive(xMutexBD);
    vTaskDelay(pdMS_TO_TICKS(2500));
  }
}

// --- 10. TAREA FREERTOS 3: TELEMETRIA THINGSBOARD + ALERTAS DISCORD ---
static void vTaskNube(void *pvParameters) {
  char tb_url[140];
  snprintf(tb_url, sizeof(tb_url),
           "https://thingsboard.cloud/api/v1/%s/telemetry", TB_ACCESS_TOKEN);

  char payload_tb[320];
  char payload_discord[340];
  int contador_segundos = 0;

  while (1) {
    if (wifi_conectado) {
      bool enviar_ahora = false;
      bool enviar_discord = false;

      xSemaphoreTake(xMutexBD, portMAX_DELAY);

      if (alerta_pendiente || contador_segundos >= 5) {
        enviar_ahora = true;
        const char *nombre = (planta_actual != -1)
                                 ? mis_plantas[planta_actual].nombre
                                 : "Sin_Planta";
        const char *uid =
            (planta_actual != -1) ? mis_plantas[planta_actual].uid : "N/A";
        int umbral =
            (planta_actual != -1) ? mis_plantas[planta_actual].umbral : 0;
        int mantto = (planta_actual != -1 && umbral == 0) ? 1 : 0;
        const char *est_b = mantto
                                ? "MANTENIMIENTO"
                                : (bomba_encendida ? "ENCENDIDA" : "APAGADA");

        snprintf(
            payload_tb, sizeof(payload_tb),
            "{\"planta\":\"%s\",\"uid\":\"%s\",\"humedad\":%d,\"umbral\":%d,"
            "\"bomba\":%d,\"estado_bomba\":\"%s\",\"modo_mantto\":%d,"
            "\"evento\":\"%s\"}",
            nombre, uid, humedad_actual, umbral, bomba_encendida ? 1 : 0, est_b,
            mantto, ultimo_evento);

        if (alerta_pendiente && strlen(DISCORD_WEBHOOK_URL) > 10) {
          snprintf(payload_discord, sizeof(payload_discord),
                   "{\"content\":\"%s\"}", texto_alerta_discord);
          enviar_discord = true;
        }

        alerta_pendiente = false;
        strncpy(ultimo_evento, "TELEMETRIA", sizeof(ultimo_evento) - 1);
        contador_segundos = 0;
      }

      xSemaphoreGive(xMutexBD);

      if (enviar_ahora) {
        enviar_http_post_json(tb_url, payload_tb, "ThingsBoard");
      }
      if (enviar_discord) {
        enviar_http_post_json(DISCORD_WEBHOOK_URL, payload_discord, "Discord");
      }
    }

    contador_segundos++;
    vTaskDelay(pdMS_TO_TICKS(1000));
  }
}

// --- 11. FUNCION PRINCIPAL ---
void app_main(void) {
  esp_err_t ret = nvs_flash_init();
  if (ret == ESP_ERR_NVS_NO_FREE_PAGES ||
      ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
    ESP_ERROR_CHECK(nvs_flash_erase());
    ret = nvs_flash_init();
  }
  ESP_ERROR_CHECK(ret);

  xMutexBD = xSemaphoreCreateMutex();
  cargar_bd_nvs();

  // Configurar relevador en Open-Drain (inicia apagado)
  gpio_reset_pin(RELE_BOMBA_PIN);
  gpio_set_level(RELE_BOMBA_PIN, 1);
  gpio_set_direction(RELE_BOMBA_PIN, GPIO_MODE_OUTPUT_OD);
  gpio_pullup_dis(RELE_BOMBA_PIN);

  // Configurar I2C para PN532
  i2c_config_t conf = {
      .mode = I2C_MODE_MASTER,
      .sda_io_num = I2C_SDA_PIN,
      .scl_io_num = I2C_SCL_PIN,
      .sda_pullup_en = GPIO_PULLUP_ENABLE,
      .scl_pullup_en = GPIO_PULLUP_ENABLE,
      .master.clk_speed = 100000,
  };
  i2c_param_config(I2C_NUM_0, &conf);
  i2c_driver_install(I2C_NUM_0, conf.mode, 0, 0, 0);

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

  // Tareas concurrentes en FreeRTOS (8192 bytes para la tarea HTTPS)
  xTaskCreate(vTaskNFCReader, "Tarea_NFC", 4096, NULL, 6, NULL);
  xTaskCreate(vTaskControlLogic, "Tarea_Control", 4096, NULL, 5, NULL);
  xTaskCreate(vTaskNube, "Tarea_Nube", 8192, NULL, 4, NULL);
}

// =========================================================================
// DRIVER BASICO I2C PARA EL PN532
// =========================================================================
static bool pn532_esperar_listo(int timeout_ms) {
  uint8_t status = 0;
  for (int t = 0; t < timeout_ms; t += 15) {
    if (i2c_master_read_from_device(I2C_NUM_0, PN532_ADDR, &status, 1,
                                    pdMS_TO_TICKS(30)) == ESP_OK) {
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
  if (i2c_master_write_to_device(I2C_NUM_0, PN532_ADDR, cmd, len,
                                 pdMS_TO_TICKS(100)) != ESP_OK)
    return false;
  if (!pn532_esperar_listo(150))
    return false;
  if (i2c_master_read_from_device(I2C_NUM_0, PN532_ADDR, rx, 7,
                                  pdMS_TO_TICKS(100)) != ESP_OK)
    return false;
  return (memcmp(&rx[1], ack, 6) == 0);
}

static bool pn532_iniciar(void) {
  const uint8_t sam_cmd[] = {0x00, 0x00, 0xFF, 0x05, 0xFB, 0xD4,
                             0x14, 0x01, 0x14, 0x01, 0x02, 0x00};
  uint8_t rx[10] = {0}, wakeup = 0x00;
  i2c_master_write_to_device(I2C_NUM_0, PN532_ADDR, &wakeup, 1,
                             pdMS_TO_TICKS(50));
  vTaskDelay(pdMS_TO_TICKS(50));
  if (!pn532_enviar_comando(sam_cmd, sizeof(sam_cmd)))
    return false;
  if (!pn532_esperar_listo(200))
    return false;
  i2c_master_read_from_device(I2C_NUM_0, PN532_ADDR, rx, 10,
                              pdMS_TO_TICKS(100));
  return (rx[6] == 0xD5 && rx[7] == 0x15);
}

static bool pn532_leer_uid(char *uid_texto) {
  const uint8_t list_cmd[] = {0x00, 0x00, 0xFF, 0x04, 0xFC, 0xD4,
                              0x4A, 0x01, 0x00, 0xE1, 0x00};
  uint8_t rx[24] = {0};
  if (!pn532_enviar_comando(list_cmd, sizeof(list_cmd)))
    return false;
  if (!pn532_esperar_listo(350))
    return false;
  if (i2c_master_read_from_device(I2C_NUM_0, PN532_ADDR, rx, 22,
                                  pdMS_TO_TICKS(100)) != ESP_OK)
    return false;

  if (rx[6] == 0xD5 && rx[7] == 0x4B && rx[8] >= 1) {
    uint8_t len = rx[13];
    if (len > 7)
      len = 7;
    uid_texto[0] = '\0';
    for (int i = 0; i < len; i++) {
      sprintf(uid_texto + strlen(uid_texto), "%02X%s", rx[14 + i],
              (i < len - 1) ? ":" : "");
    }
    return true;
  }
  return false;
}