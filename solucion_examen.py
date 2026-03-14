import asyncio
import aiohttp
from datetime import datetime, timezone

# ─── CONFIGURACIÓN ────────────────────────────────────────────────────────────
BASE_URL = "http://ecomarket.local/api/v1"
TOKEN = "token_de_prueba_123456789012345"
INTERVALO_BASE = 5
INTERVALO_MAX = 60
TIMEOUT = 10

# ─── INTERFAZ OBSERVADOR ──────────────────────────────────────────────────────
class Observador:
    async def actualizar(self, inventario):
        pass

# ─── OBSERVADORES CONCRETOS ───────────────────────────────────────────────────
class ModuloCompras(Observador):
    async def actualizar(self, inventario):
        # Muestra en consola los productos que tengan el status adecuado
        productos = inventario.get("productos", [])
        for prod in productos:
            if prod.get("status") == "BAJO_MINIMO":
                print(f"[Compras] Atencion: Producto {prod['nombre']} ({prod['id']}) se esta agotando.")

class ModuloAlertas(Observador):
    async def actualizar(self, inventario):
        productos = inventario.get("productos", [])
        for prod in productos:
            if prod.get("status") == "BAJO_MINIMO":
                await self._mandar_alerta(prod)
    
    async def _mandar_alerta(self, producto):
        url = f"{BASE_URL}/alertas"
        headers = {
            "Authorization": f"Bearer {TOKEN}",
            "Content-Type": "application/json"
        }
        
        # timestamp en formato ISO 8601
        ahora = datetime.now(timezone.utc).isoformat()
        
        body = {
            "producto_id": producto["id"],
            "stock_actual": producto["stock"],
            "stock_minimo": producto["stock_minimo"],
            "timestamp": ahora
        }
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, json=body, timeout=TIMEOUT) as res:
                    if res.status == 201:
                        print(f"[Alertas] Todo bien, alerta enviada para {producto['id']}")
                    elif res.status == 422:
                        print(f"[Alertas] Error 422: Faltan datos o algo esta mal en la alerta de {producto['id']}")
                    else:
                        print(f"[Alertas] No se pudo crear alerta, codigo: {res.status}")
        except Exception as e:
            print(f"[Alertas] Error de red al tratar de enviar alerta: {e}")

# ─── OBSERVABLE (EL MONITOR) ──────────────────────────────────────────────────
class MonitorInventario:
    def __init__(self):
        self._observadores = []
        self._ultimo_etag = None
        self._ultimo_estado = None
        self._ejecutando = False
        self._intervalo = INTERVALO_BASE

    def suscribir(self, obs: Observador):
        if obs not in self._observadores:
            self._observadores.append(obs)

    def desuscribir(self, obs: Observador):
        if obs in self._observadores:
            self._observadores.remove(obs)

    async def _notificar(self, inventario):
        # iterar y actualizar, protegiendo con un try por si alguno crashea
        for obs in self._observadores:
            try:
                await obs.actualizar(inventario)
            except Exception as e:
                print(f"[Monitor] Uy, fallo un observador: {e}")

    async def _consultar_inventario(self):
        url = f"{BASE_URL}/inventario"
        headers = {
            "Authorization": f"Bearer {TOKEN}",
            "Accept": "application/json"
        }
        
        # si ya tenemos un ETag guardado, lo mandamos
        if self._ultimo_etag is not None:
            headers["If-None-Match"] = self._ultimo_etag

        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, headers=headers, timeout=TIMEOUT) as response:
                    status = response.status
                    
                    if status == 200:
                        datos = await response.json()
                        
                        # validar rapido si si trae productos
                        if datos is None or "productos" not in datos:
                            print("[Monitor] Respuesta incompleta, ignorando")
                            return None
                            
                        self._ultimo_etag = response.headers.get("ETag")
                        self._ultimo_estado = datos
                        return datos
                        
                    elif status == 304:
                        return None
                        
                    elif 400 <= status < 500:
                        print(f"[Monitor] Error {status}: El request esta mal formulado o el token fallo.")
                        return None
                        
                    elif status >= 500:
                        # el servidor esta caido, hacemos backoff
                        self._intervalo = min(self._intervalo * 2, INTERVALO_MAX)
                        print(f"[Monitor] Error 500, subiendo el backoff a {self._intervalo}s")
                        return None

        except (asyncio.TimeoutError, aiohttp.ClientError) as e:
            # error de red, solo avisamos y ya
            print(f"[Monitor] Problema de conexion, reintentaremos... ({type(e).__name__})")
            return None
        except Exception as e:
            print(f"[Monitor] Excepcion random: {e}")
            return None

    async def iniciar(self):
        self._ejecutando = True
        print("Arrancando el monitor de inventario...")
        
        while self._ejecutando:
            nuevos_datos = await self._consultar_inventario()
            
            if nuevos_datos is not None:
                # si regreso 200 y traia datos, notificamos
                await self._notificar(nuevos_datos)
                # reseteamos el backoff ya que funciono bien
                self._intervalo = INTERVALO_BASE
            
            # sleep que NO bloquea
            await asyncio.sleep(self._intervalo)

    def detener(self):
        print("Apagando monitor...")
        self._ejecutando = False

# ─── PRUEBA RAPIDA ────────────────────────────────────────────────────────────
async def main():
    monitor = MonitorInventario()
    monitor.suscribir(ModuloCompras())
    monitor.suscribir(ModuloAlertas())
    
    # corremos el monitor en background para poder detenerlo luego si quisieramos
    tarea = asyncio.create_task(monitor.iniciar())
    
    # lo dejamos correr unos 15 segundos de prueba
    await asyncio.sleep(15)
    monitor.detener()
    await tarea

if __name__ == "__main__":
    asyncio.run(main())
