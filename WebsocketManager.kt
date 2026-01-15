
import android.content.Context
import android.content.Intent
import android.os.Handler
import android.os.Looper
import android.util.Log
import com.irveni.doorbell.BuildConfig
import com.irveni.doorbell.functions.Common.Companion.LONG_LIVE_HA_TOKEN
import com.irveni.doorbell.functions.Common.Companion.prefs
import com.irveni.doorbell.iot.HaApi
import com.irveni.doorbell.iot.HaApi.iOTToken
import com.irveni.doorbell.iot.HaApi.updateTokenIp
import com.irveni.doorbell.iot.HaApi.uploadHaApiToken
import com.irveni.doorbell.iot.HaApi.webSocketId
import com.irveni.doorbell.utils.TermuxCmd
import com.irveni.doorbell.utils.openTermuxApplication

import com.irveni.doorbell.utils.termuxAlive
import com.macrovideo.sdk.tools.Functions.isNetworkAvailable
import kotlinx.coroutines.*
import okhttp3.*
import org.json.JSONObject
import java.lang.ref.WeakReference
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random


class WebSocketManager(var contextRef: Context) {
    private val timeOut = 10000L
    private val MAX_FAILURES = 5
//    private const val MAX_UNKNOWN_RESPONSES = 20

    private var webSocket: WebSocket? = null
    var isConnected = false
    private var socketUrl: String? = null
    private var authToken: String? = null

    private val client = OkHttpClient.Builder()
        .connectTimeout(15, TimeUnit.SECONDS)
        .readTimeout(15, TimeUnit.SECONDS)
        .build()

    private val responseListeners = mutableMapOf<Int, Pair<String, (String?) -> Unit>>()
    private val pendingRequests = mutableListOf<Triple<Int, JSONObject, (String?) -> Unit>>()
    private val failureCount = AtomicInteger(0)

    //    private val unknownCount = AtomicInteger(0)
    private val isReconnecting = AtomicBoolean(false)
    val isOpenHomeassistant = AtomicBoolean(true)


    fun initialize(url: String) {
        socketUrl = url
        authToken = iOTToken
        connect()
    }

    private fun connect() {
        val request =
            Request.Builder().url(socketUrl ?: "ws://localhost:8123/api/websocket").build()

        webSocket = client.newWebSocket(request, object : WebSocketListener() {
            override fun onOpen(ws: WebSocket, response: Response) {
                isOpenHomeassistant.set(true)
                isConnected = true
                sendAuth()

                CoroutineScope(Dispatchers.IO).launch {
                    delay(500)
                    synchronized(pendingRequests) {
                        val snapshot = pendingRequests.toList() // safe copy
                        for ((id, json, callback) in snapshot) {
                            sendRequest(json, id, callback)
                        }
                        pendingRequests.clear()
                    }

                }
            }

            override fun onMessage(ws: WebSocket, text: String) {
                Log.d("WebSocket", "📥 Received: $text")
                val json = JSONObject(text)
                val id = json.optInt("id", -1)
                val type = json.optString("type", "")

                if (id != -1) {
                    val entry = synchronized(responseListeners) { responseListeners[id] }
                    if (entry != null) {
                        val (requestType, callback) = entry
                        if (requestType == "subscribe_entities") {
                            if (type == "event") {
                                callback(text)
                                synchronized(responseListeners) { responseListeners.remove(id) }
                            }
                        } else {
                            synchronized(responseListeners) { responseListeners.remove(id) }
                            callback(text)
                        }
                        failureCount.set(0)
                    } else {
                        Log.w("WebSocket", "⚠️ Unknown response ID: $id")
//                        if (unknownCount.incrementAndGet() >= MAX_UNKNOWN_RESPONSES) {
//                            unknownCount.set(0)
//                            reconnect()
//                        }
                    }
                } else {
                    when (type) {
                        "auth_invalid" -> {
                            val tokenRequest = JSONObject().apply {
                                put(
                                    "client_name",
                                    "token_${Random.nextLong()}_${Random.nextLong()}"
                                )
                                put("type", "auth/long_lived_access_token")
                                put("lifespan", 3650)
                                put("id", nextId())
                            }
                            sendRaw(tokenRequest)
                        }

                        "result" -> {
                            val result = json.optString("result")
                            if (result.isNotEmpty()) {
                                prefs?.edit()?.putString(LONG_LIVE_HA_TOKEN, result)?.apply()
                                CoroutineScope(Dispatchers.IO).launch {
                                    uploadHaApiToken(
                                        prefs?.getString("device_name", "").orEmpty(),
                                        result
                                    )
                                }
                            } else if (prefs?.getString(LONG_LIVE_HA_TOKEN, "")
                                    ?.isEmpty() == true
                            ) {

                                val tokenRequest = JSONObject().apply {
                                    put(
                                        "client_name",
                                        "token_${Random.nextLong()}_${Random.nextLong()}"
                                    )
                                    put("type", "auth/long_lived_access_token")
                                    put("lifespan", 3650)
                                    put("id", nextId())
                                }
                                sendRaw(tokenRequest)
                            }
                        }
                    }

                }
            }

            override fun onFailure(ws: WebSocket, t: Throwable, response: Response?) {
                isConnected = false
                Log.e("WebSocket", "❌ Failure: ${t.message}")
                Log.w("WebSocket", "Reconnect already in progress, skipping...")
                if (isNetworkAvailable(contextRef)) {
                    if (termuxAlive) {

                        if (isOpenHomeassistant.compareAndSet(true, false)) {
                            var intent = Intent()
                            intent.action = "com.termux.open.hass"
                            intent.putExtra(
                                "streamingUrl",
                                BuildConfig.STREAMING_URL.replace("https://", "")
                            )
                            intent.putExtra("ringUrl", BuildConfig.RING_URL)


                            intent.putExtra(TermuxCmd.OPEN_HASS.cmd, "OPEN_TERMUX")
                            contextRef.sendBroadcast(intent)
                        }
                    } else {
                        openTermuxApplication(contextRef)
                    }
                }

            }

            override fun onClosing(ws: WebSocket, code: Int, reason: String) {
                Log.d("WebSocket", "🔌 Closing: $reason")
                isConnected = false
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                super.onClosed(webSocket, code, reason)
                Handler(Looper.getMainLooper()).postDelayed({
                    reconnect()
                },2500)

            }
        })
    }

    private fun sendAuth() {
        authToken?.let {
            val authJson = JSONObject().apply {
                put("type", "auth")
                put("access_token", it)
            }
            sendRaw(authJson)
        }
    }

    fun sendRequest(json: JSONObject, id: Int, callback: (String?) -> Unit) {
        val type = json.optString("type", "")
        json.put("id", id)

        synchronized(responseListeners) {
            responseListeners[id] = type to callback
        }

        if (!isConnected) {
            synchronized(pendingRequests) {
                pendingRequests.add(Triple(id, json, callback))
            }
            reconnect()
            return
        }

        sendRaw(json)

        CoroutineScope(Dispatchers.IO).launch {
            delay(timeOut)
            val removed = synchronized(responseListeners) { responseListeners.remove(id) }
            if (removed != null) {
                Log.e("WebSocket", "⏱ Timeout for id: $id")
                callback(null)
                if (failureCount.incrementAndGet() >= MAX_FAILURES) {
                    reconnect()
                }
            }
        }
    }

    private fun sendRaw(json: JSONObject) {
        if (!isConnected) {
            Log.w("WebSocket", "⚠️ Cannot send while disconnected.")
            reconnect()
        } else {
            Log.d("WebSocket", "📤 Sending: $json")
            webSocket?.send(json.toString())
        }
    }

    fun disconnect() {
        // Close the WebSocket gracefully
        webSocket?.let {
            try {
                it.close(1000, "Closed by user") // normal closure
            } catch (e: Exception) {
                Log.w("WebSocket", "WebSocket close failed: ${e.message}")
            }
            try {
                it.cancel() // cancel any ongoing work
            } catch (e: Exception) {
                Log.w("WebSocket", "WebSocket cancel failed: ${e.message}")
            }
        }

        // Clear references
        webSocket = null
        isConnected = false
        failureCount.set(0)
        webSocketId.set(1)

        // Clear listeners to avoid memory leaks
        responseListeners.clear()
    }

    fun reconnect() {
        if (!isReconnecting.compareAndSet(false, true)) {
            Log.w("WebSocket", "Reconnect already in progress, skipping...")
            return
        }

        CoroutineScope(Dispatchers.IO).launch {
            try {
                Log.i("WebSocket", "🔁 Starting reconnect...")
                disconnect()
                updateTokenIp()
                authToken = iOTToken
                connect()
            } catch (e: Exception) {

                Log.e("WebSocket", "Reconnect failed: ${e.message}")
            } finally {
                isReconnecting.set(false)
                Log.i("WebSocket", "✅ Reconnect flow ended.")
            }
        }
    }


    private fun nextId(): Int = webSocketId.getAndIncrement()
}
