package com.p2p.bridge

import android.app.Activity
import android.content.Intent
import android.net.Uri
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.view.KeyEvent
import android.view.View
import android.widget.Button
import android.widget.CheckBox
import android.widget.ScrollView
import android.widget.TextView
import android.widget.Toast
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL
import kotlin.concurrent.thread

/**
 * Android TV / Leanback launcher & diagnostics screen.
 *
 * Behaviors:
 *  - Auto-starts the BridgeService on launch (zero manual clicks required).
 *  - If Stremio is installed and auto-launch is enabled (default), launches Stremio after a 2-second
 *    safety cushion unless any D-pad key is pressed to inspect settings/logs.
 *  - One-click "Install Addon in Stremio" deep-link (stremio://127.0.0.1:8080/manifest.json).
 */
class MainActivity : Activity(), BridgeState.Listener {

    companion object {
        const val STREMIO_PACKAGE = "com.stremio.one"
        private const val COUNTDOWN_SECONDS = 2
    }

    private lateinit var status: TextView
    private lateinit var stats: TextView
    private lateinit var launchStatus: TextView
    private lateinit var btnToggle: Button
    private lateinit var btnLaunchStremio: Button
    private lateinit var btnInstallAddon: Button
    private lateinit var portValue: TextView
    private lateinit var logText: TextView
    private lateinit var logScroll: ScrollView
    private lateinit var chkAutostart: CheckBox
    private lateinit var chkAutoLaunch: CheckBox

    private val main = Handler(Looper.getMainLooper())
    private var port = Prefs.DEFAULT_PORT
    private var logLines = 0

    @Volatile private var polling = false
    private var countdownRemaining = COUNTDOWN_SECONDS
    private var countdownCancelled = false

    private val applyPortRunnable = Runnable {
        if (isActive()) BridgeService.start(this, port)
    }

    private val autoLaunchRunnable = object : Runnable {
        override fun run() {
            if (countdownCancelled || isFinishing || isDestroyed) return
            if (countdownRemaining > 0) {
                launchStatus.visibility = View.VISIBLE
                launchStatus.text = getString(R.string.auto_launching, countdownRemaining)
                countdownRemaining--
                main.postDelayed(this, 1000)
            } else {
                launchStremio(finishOnLaunch = true)
            }
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_main)

        status = findViewById(R.id.status)
        stats = findViewById(R.id.stats)
        launchStatus = findViewById(R.id.launchStatus)
        btnToggle = findViewById(R.id.btnToggle)
        btnLaunchStremio = findViewById(R.id.btnLaunchStremio)
        btnInstallAddon = findViewById(R.id.btnInstallAddon)
        portValue = findViewById(R.id.portValue)
        logText = findViewById(R.id.logText)
        logScroll = findViewById(R.id.logScroll)
        chkAutostart = findViewById(R.id.chkAutostart)
        chkAutoLaunch = findViewById(R.id.chkAutoLaunch)
        val btnMinus = findViewById<Button>(R.id.btnPortMinus)
        val btnPlus = findViewById<Button>(R.id.btnPortPlus)

        port = Prefs.port(this)
        portValue.text = port.toString()

        chkAutostart.isChecked = Prefs.autostart(this)
        chkAutostart.setOnCheckedChangeListener { _, checked ->
            cancelAutoLaunch()
            Prefs.setAutostart(this, checked)
        }

        chkAutoLaunch.isChecked = Prefs.autoLaunch(this)
        chkAutoLaunch.setOnCheckedChangeListener { _, checked ->
            cancelAutoLaunch()
            Prefs.setAutoLaunch(this, checked)
        }

        btnToggle.setOnClickListener {
            cancelAutoLaunch()
            if (isActive()) BridgeService.stop(this) else BridgeService.start(this, port)
        }

        btnLaunchStremio.setOnClickListener {
            cancelAutoLaunch()
            launchStremio(finishOnLaunch = false)
        }

        btnInstallAddon.setOnClickListener {
            cancelAutoLaunch()
            installAddonInStremio()
        }

        btnMinus.setOnClickListener { cancelAutoLaunch(); changePort(-1) }
        btnMinus.setOnLongClickListener { cancelAutoLaunch(); changePort(-100); true }
        btnPlus.setOnClickListener { cancelAutoLaunch(); changePort(+1) }
        btnPlus.setOnLongClickListener { cancelAutoLaunch(); changePort(+100); true }

        renderLogs()
        renderState()

        // 1. Auto-start the bridge service immediately on launch
        if (!isActive()) {
            BridgeService.start(this, port)
        }

        // 2. Check Stremio installation and schedule auto-launch if configured
        val stremioInstalled = isPackageInstalled(STREMIO_PACKAGE)
        if (!stremioInstalled) {
            launchStatus.visibility = View.VISIBLE
            launchStatus.text = getString(R.string.stremio_not_found)
            btnLaunchStremio.isEnabled = false
            btnInstallAddon.isEnabled = false
            btnToggle.requestFocus()
        } else if (Prefs.autoLaunch(this)) {
            launchStatus.visibility = View.VISIBLE
            launchStatus.text = getString(R.string.auto_launching, countdownRemaining)
            btnLaunchStremio.requestFocus()
            main.postDelayed(autoLaunchRunnable, 1000)
        } else {
            btnLaunchStremio.requestFocus()
        }
    }

    override fun dispatchKeyEvent(event: KeyEvent): Boolean {
        // Any user interaction with the remote cancels the automatic countdown to let them inspect settings.
        if (event.action == KeyEvent.ACTION_DOWN && !countdownCancelled && countdownRemaining > 0) {
            cancelAutoLaunch()
        }
        return super.dispatchKeyEvent(event)
    }

    private fun cancelAutoLaunch() {
        if (!countdownCancelled) {
            countdownCancelled = true
            main.removeCallbacks(autoLaunchRunnable)
            launchStatus.text = getString(R.string.auto_launch_cancelled)
            launchStatus.postDelayed({
                if (countdownCancelled) launchStatus.visibility = View.GONE
            }, 3000)
        }
    }

    private fun launchStremio(finishOnLaunch: Boolean) {
        val intent = packageManager.getLaunchIntentForPackage(STREMIO_PACKAGE)
        if (intent != null) {
            intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            startActivity(intent)
            if (finishOnLaunch) {
                finish()
            }
        } else {
            Toast.makeText(this, R.string.stremio_not_found, Toast.LENGTH_SHORT).show()
        }
    }

    private fun installAddonInStremio() {
        val manifestUri = Uri.parse("stremio://127.0.0.1:$port/manifest.json")
        try {
            val intent = Intent(Intent.ACTION_VIEW, manifestUri)
            intent.setPackage(STREMIO_PACKAGE)
            intent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            startActivity(intent)
        } catch (_: Exception) {
            try {
                // Fallback: try opening without restricting to package
                val fallbackIntent = Intent(Intent.ACTION_VIEW, manifestUri)
                fallbackIntent.addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
                startActivity(fallbackIntent)
            } catch (err: Exception) {
                Toast.makeText(
                    this,
                    "En Stremio -> Addons, agrega la URL: http://127.0.0.1:$port/manifest.json",
                    Toast.LENGTH_LONG
                ).show()
            }
        }
    }

    private fun isPackageInstalled(packageName: String): Boolean {
        return try {
            packageManager.getPackageInfo(packageName, 0)
            true
        } catch (_: Exception) {
            false
        }
    }

    override fun onStart() {
        super.onStart()
        BridgeState.addListener(this)
        renderLogs()
        renderState()
    }

    override fun onResume() {
        super.onResume()
        startHealthPolling()
    }

    override fun onPause() {
        polling = false
        super.onPause()
    }

    override fun onStop() {
        BridgeState.removeListener(this)
        main.removeCallbacks(applyPortRunnable)
        super.onStop()
    }

    override fun onDestroy() {
        main.removeCallbacks(autoLaunchRunnable)
        super.onDestroy()
    }

    // ---- BridgeState.Listener (main thread)

    override fun onStateChanged() = renderState()

    override fun onLog(line: String) {
        logLines++
        if (logLines > 600) {
            renderLogs()
            return
        }
        logText.append(line + "\n")
        scrollLogToEnd()
    }

    // ---- rendering

    private fun isActive(): Boolean = when (BridgeState.status) {
        BridgeState.Status.STARTING, BridgeState.Status.RUNNING, BridgeState.Status.RESTARTING -> true
        else -> false
    }

    private fun renderState() {
        val st = BridgeState.status
        val (text, color) = when (st) {
            BridgeState.Status.STOPPED -> getString(R.string.state_stopped) to R.color.text_dim
            BridgeState.Status.STARTING -> getString(R.string.state_starting) to R.color.warn
            BridgeState.Status.RUNNING -> getString(R.string.state_running, BridgeState.port) to R.color.ok
            BridgeState.Status.RESTARTING ->
                getString(R.string.state_restarting, BridgeState.detail.toIntOrNull() ?: 0) to R.color.warn
            BridgeState.Status.ERROR -> getString(R.string.state_error, BridgeState.detail) to R.color.err
        }
        status.text = text
        status.setTextColor(resources.getColor(color, theme))
        btnToggle.setText(if (isActive()) R.string.btn_stop else R.string.btn_start)
        if (st != BridgeState.Status.RUNNING) stats.text = ""
    }

    private fun renderLogs() {
        val lines = BridgeState.logSnapshot().takeLast(300)
        logLines = lines.size
        logText.text = lines.joinToString("\n", postfix = if (lines.isEmpty()) "" else "\n")
        scrollLogToEnd()
    }

    private fun scrollLogToEnd() {
        logScroll.post { logScroll.scrollTo(0, logText.height) }
    }

    private fun changePort(delta: Int) {
        port = (port + delta).coerceIn(1024, 65535)
        Prefs.setPort(this, port)
        portValue.text = port.toString()
        main.removeCallbacks(applyPortRunnable)
        main.postDelayed(applyPortRunnable, 900)
    }

    // ---- live /health

    private fun startHealthPolling() {
        if (polling) return
        polling = true
        thread(name = "health-poll", isDaemon = true) {
            while (polling) {
                val text = if (BridgeState.status == BridgeState.Status.RUNNING) fetchHealth(BridgeState.port) else null
                if (text != null) main.post { if (BridgeState.status == BridgeState.Status.RUNNING) stats.text = text }
                try { Thread.sleep(3000) } catch (_: InterruptedException) { return@thread }
            }
        }
    }

    private fun fetchHealth(port: Int): String? = try {
        val c = URL("http://127.0.0.1:$port/health").openConnection() as HttpURLConnection
        c.connectTimeout = 1500
        c.readTimeout = 1500
        val body = try { c.inputStream.bufferedReader().readText() } finally { c.disconnect() }
        val j = JSONObject(body)
        val mem = j.getJSONObject("memory")
        val cache = j.getJSONObject("cache")
        val torrents = j.optJSONArray("torrents")
        var peers = 0
        var name = ""
        if (torrents != null && torrents.length() > 0) {
            val t = torrents.getJSONObject(0)
            peers = t.optInt("activePeers")
            name = t.optString("name")
        }
        "RAM Go: %.0f MB · Caché: %.0f/%d MB · Peers: %d · Seeds: %d%s".format(
            mem.optDouble("goSysMB"), cache.optDouble("usedMB"), cache.optInt("budgetMB"),
            peers, j.optInt("seedsTotal"), if (name.isNotEmpty()) " · $name" else ""
        )
    } catch (_: Exception) {
        null
    }
}
