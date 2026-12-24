# vidfetch-vedeo-downloder
this is create by using ai 

com.vidfetch.downloader.engine


package com.vidfetch.downloader.engine

import android.content.Context
import com.vidfetch.downloader.data.AppSettings
import com.vidfetch.downloader.data.ContainerFormat
import com.vidfetch.downloader.data.DownloadState
import com.vidfetch.downloader.data.DownloadTask
import com.vidfetch.downloader.data.FormatHelpers
import com.vidfetch.downloader.data.FormatOption
import com.vidfetch.downloader.data.PreferencesStore
import com.vidfetch.downloader.data.QualityPreset
import com.vidfetch.downloader.data.SavedMediaItem
import com.vidfetch.downloader.data.VideoMetadata
import com.yausername.ffmpeg.FFmpeg
import com.yausername.youtubedl_android.YoutubeDL
import com.yausername.youtubedl_android.YoutubeDLRequest
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import java.io.File
import java.util.UUID

class DownloadRepository private constructor(private val appContext: Context) {

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val prefs = PreferencesStore(appContext)
    private val initMutex = Mutex()
    private val downloadSemaphore = Mutex()

    private val _engineReady = MutableStateFlow(false)
    val engineReady: StateFlow<Boolean> = _engineReady.asStateFlow()

    private val _engineError = MutableStateFlow<String?>(null)
    val engineError: StateFlow<String?> = _engineError.asStateFlow()

    private val _ytDlpVersion = MutableStateFlow("Checking...")
    val ytDlpVersion: StateFlow<String> = _ytDlpVersion.asStateFlow()

    private val _settings = MutableStateFlow(prefs.loadSettings())
    val settings: StateFlow<AppSettings> = _settings.asStateFlow()

    private val _tasks = MutableStateFlow<List<DownloadTask>>(emptyList())
    val tasks: StateFlow<List<DownloadTask>> = _tasks.asStateFlow()

    private val _history = MutableStateFlow(prefs.loadHistory())
    val history: StateFlow<List<SavedMediaItem>> = _history.asStateFlow()

    private val activeProcessIds = mutableMapOf<String, String>()

    suspend fun ensureInitialized(): Result<Unit> = initMutex.withLock {
        if (_engineReady.value) return Result.success(Unit)
        return withContext(Dispatchers.IO) {
            runCatching {
                YoutubeDL.getInstance().init(appContext)
                FFmpeg.getInstance().init(appContext)
                _ytDlpVersion.value = YoutubeDL.getInstance().version(appContext) ?: "Bundled"
                _engineError.value = null
                _engineReady.value = true
            }.onFailure { err ->
                _engineError.value = err.message ?: "Failed to initialize download engine."
            }
        }
    }

    fun warmUpAsync() {
        scope.launch {
            ensureInitialized()
        }
    }

    fun updateSettings(transform: (AppSettings) -> AppSettings) {
        val updated = transform(_settings.value)
        _settings.value = updated
        prefs.saveSettings(updated)
    }

    suspend fun fetchVideoInfo(rawUrl: String): Result<VideoMetadata> = withContext(Dispatchers.IO) {
        val cleanUrl = FormatHelpers.extractFirstUrl(rawUrl.trim()) ?: rawUrl.trim()
        if (!FormatHelpers.isValidHttpUrl(cleanUrl)) {
            return@withContext Result.failure(IllegalArgumentException("Please enter a valid http:// or https:// link."))
        }

        ensureInitialized().onFailure { return@withContext Result.failure(it) }

        runCatching {
            val request = YoutubeDLRequest(cleanUrl).apply {
                addOption("--no-playlist")
                addOption("--no-warnings")
            }
            val info = YoutubeDL.getInstance().getInfo(request)
            val parsedFormats = info.formats.orEmpty().mapNotNull { fmt ->
                val fmtId = fmt.formatId?.takeIf { it.isNotBlank() } ?: return@mapNotNull null
                val vcodec = fmt.vcodec
                val acodec = fmt.acodec
                val hasVideo = !vcodec.isNullOrBlank() && vcodec != "none"
                val hasAudio = !acodec.isNullOrBlank() && acodec != "none"
                if (!hasVideo && !hasAudio) return@mapNotNull null

                val size = when {
                    fmt.fileSize > 0L -> fmt.fileSize
                    fmt.fileSizeApproximate > 0L -> fmt.fileSizeApproximate
                    else -> 0L
                }
                val fpsInt = fmt.fps
                val tbrDouble = fmt.tbr.toDouble().takeIf { it > 0.0 }

                FormatOption(
                    formatId = fmtId,
                    ext = fmt.ext?.ifBlank { "mp4" } ?: "mp4",
                    width = fmt.width.takeIf { it > 0 },
                    height = fmt.height.takeIf { it > 0 },
                    fps = fpsInt.takeIf { it > 0 },
                    vcodec = vcodec,
                    acodec = acodec,
                    fileSizeBytes = size,
                    bitrateKbps = tbrDouble,
                    isAudioOnly = !hasVideo && hasAudio,
                    hasAudio = hasAudio,
                    hasVideo = hasVideo,
                    note = fmt.formatNote?.takeIf { it.isNotBlank() }
                )
            }

            VideoMetadata(
                url = info.webpageUrl?.takeIf { it.isNotBlank() } ?: cleanUrl,
                title = info.title?.takeIf { it.isNotBlank() } ?: "Video",
                uploader = info.uploader?.takeIf { it.isNotBlank() },
                durationSeconds = info.duration.toLong().coerceAtLeast(0L),
                thumbnailUrl = info.thumbnail?.takeIf { it.isNotBlank() },
                extractorName = info.extractor?.takeIf { it.isNotBlank() },
                formats = FormatHelpers.deduplicateFormats(parsedFormats)
            )
        }.recoverCatching { err ->
            val msg = err.message.orEmpty()
            val friendly = when {
                msg.contains("Unsupported URL", ignoreCase = true) ->
                    "This link is not directly supported. Try updating yt-dlp in Settings or using a direct video URL."
                msg.contains("Private video", ignoreCase = true) ||
                    msg.contains("Sign in", ignoreCase = true) ->
                    "This video requires login or is private and cannot be downloaded."
                msg.contains("DRM", ignoreCase = true) ->
                    "DRM-protected streams are not supported."
                else -> msg.lineSequence().lastOrNull { it.isNotBlank() } ?: "Could not inspect video link."
            }
            throw IllegalStateException(friendly, err)
        }
    }

    fun enqueueDownload(
        rawUrl: String,
        titleHint: String?,
        thumbnailUrl: String?,
        preset: QualityPreset,
        exactFormat: FormatOption? = null
    ): Result<DownloadTask> {
        val cleanUrl = FormatHelpers.extractFirstUrl(rawUrl.trim()) ?: rawUrl.trim()
        if (!FormatHelpers.isValidHttpUrl(cleanUrl)) {
            return Result.failure(IllegalArgumentException("Please enter a valid http:// or https:// link."))
        }

        val currentSettings = _settings.value
        val isAudioOnly = exactFormat?.isAudioOnly ?: preset.isAudioOnly
        val selector = FormatHelpers.buildFormatSelector(
            preset = preset,
            container = currentSettings.containerFormat,
            exactFormat = exactFormat
        )
        val qualityLabel = exactFormat?.let {
            "${it.qualityLabel} • ${it.ext.uppercase()}"
        } ?: preset.label

        val taskId = UUID.randomUUID().toString()
        val task = DownloadTask(
            id = taskId,
            url = cleanUrl,
            title = titleHint?.takeIf { it.isNotBlank() } ?: "Fetching video...",
            thumbnailUrl = thumbnailUrl,
            qualityLabel = qualityLabel,
            formatSelector = selector,
            isAudioOnly = isAudioOnly,
            containerFormat = currentSettings.containerFormat,
            state = DownloadState.QUEUED,
            statusLine = "Queued ($qualityLabel)"
        )

        _tasks.update { listOf(task) + it }
        DownloadForegroundService.start(appContext)

        scope.launch {
            runDownloadTask(task, currentSettings)
        }

        return Result.success(task)
    }

    private suspend fun runDownloadTask(task: DownloadTask, settings: AppSettings) {
        val workRoot = File(appContext.getExternalFilesDir(null) ?: appContext.filesDir, "work")
        val jobDir = File(workRoot, task.id)
        val processId = "vidfetch_${task.id}"

        try {
            downloadSemaphore.withLock {
                // Bail out if cancelled while queued
                val latestState = _tasks.value.firstOrNull { it.id == task.id }?.state
                if (latestState == DownloadState.CANCELLED) return

                updateTask(task.id) {
                    it.copy(state = DownloadState.DOWNLOADING, statusLine = "Initializing engine...")
                }

                ensureInitialized().getOrThrow()

                if (jobDir.exists()) jobDir.deleteRecursively()
                jobDir.mkdirs()

                val outputTemplate = File(jobDir, "%(title).90s.%(ext)s").absolutePath
                val request = YoutubeDLRequest(task.url).apply {
                    addOption("-f", task.formatSelector)
                    addOption("-o", outputTemplate)
                    addOption("--no-playlist")
                    addOption("--no-mtime")
                    addOption("--newline")
                    addOption("--progress")
                    if (settings.restrictFilenames) {
                        addOption("--restrict-filenames")
                    }
                    if (task.isAudioOnly) {
                        addOption("-x")
                        addOption("--audio-format", "m4a")
                    } else if (settings.containerFormat == ContainerFormat.MP4) {
                        addOption("--merge-output-format", "mp4")
                    } else {
                        addOption("--merge-output-format", "mkv")
                    }
                    if (settings.embedSubtitles && !task.isAudioOnly) {
                        addOption("--embed-subs")
                        addOption("--sub-langs", "en.*,all,-live_chat")
                    }
                }

                synchronized(activeProcessIds) {
                    activeProcessIds[task.id] = processId
                }

                updateTask(task.id) {
                    it.copy(statusLine = "Connecting to stream...")
                }

                YoutubeDL.getInstance().execute(request, processId) { progress, etaSeconds, line ->
                    val cleanedLine = FormatHelpers.parseStatusLine(line)
                    val isMerging = FormatHelpers.isMergingLine(line)
                    updateTask(task.id) { current ->
                        if (current.state == DownloadState.CANCELLED) {
                            current
                        } else {
                            val clamped = progress.coerceIn(0f, 100f)
                            val nextState = if (isMerging) DownloadState.MERGING else DownloadState.DOWNLOADING
                            val etaText = if (!isMerging && etaSeconds > 0) " • ${FormatHelpers.formatEta(etaSeconds)}" else ""
                            val status = when {
                                isMerging -> cleanedLine.ifBlank { "Merging streams with FFmpeg..." }
                                cleanedLine.isNotBlank() -> cleanedLine
                                clamped > 0f -> "${clamped.toInt()}%$etaText"
                                else -> current.statusLine
                            }
                            current.copy(
                                state = nextState,
                                progressPercent = if (isMerging) 99f else maxOf(current.progressPercent, clamped),
                                etaSeconds = etaSeconds,
                                statusLine = status
                            )
                        }
                    }
                }

                synchronized(activeProcessIds) {
                    activeProcessIds.remove(task.id)
                }

                val afterState = _tasks.value.firstOrNull { it.id == task.id }?.state
                if (afterState == DownloadState.CANCELLED) return

                val downloadedFile = findResultFile(jobDir)
                    ?: throw IllegalStateException("Download completed but output file was not found.")

                updateTask(task.id) {
                    it.copy(
                        state = DownloadState.SAVING,
                        progressPercent = 100f,
                        statusLine = "Saving to Downloads/VidFetch..."
                    )
                }

                val titleForFile = if (task.title.startsWith("Fetching")) {
                    downloadedFile.nameWithoutExtension
                } else {
                    task.title
                }

                val published = MediaStorePublisher.publishToDownloads(
                    context = appContext,
                    sourceFile = downloadedFile,
                    preferredTitle = titleForFile,
                    isAudioOnly = task.isAudioOnly
                )

                val savedItem = SavedMediaItem(
                    id = task.id,
                    title = titleForFile,
                    fileName = published.fileName,
                    uriString = published.uriString,
                    mimeType = published.mimeType,
                    qualityLabel = task.qualityLabel,
                    sizeBytes = published.sizeBytes,
                    isAudioOnly = task.isAudioOnly,
                    thumbnailUrl = task.thumbnailUrl,
                    sourceUrl = task.url,
                    completedAtMillis = System.currentTimeMillis()
                )

                _history.update { listOf(savedItem) + it }
                prefs.saveHistory(_history.value)

                updateTask(task.id) {
                    it.copy(
                        title = titleForFile,
                        state = DownloadState.COMPLETED,
                        progressPercent = 100f,
                        etaSeconds = 0L,
                        statusLine = "Saved (${FormatHelpers.formatBytes(published.sizeBytes)})",
                        savedUri = published.uriString,
                        savedFileName = published.fileName,
                        mimeType = published.mimeType,
                        fileSizeBytes = published.sizeBytes
                    )
                }

                DownloadForegroundService.notifyCompleted(
                    context = appContext,
                    id = task.id.hashCode(),
                    title = titleForFile,
                    subtitle = "${task.qualityLabel} • ${FormatHelpers.formatBytes(published.sizeBytes)}"
                )
            }
        } catch (e: CancellationException) {
            updateTask(task.id) {
                it.copy(state = DownloadState.CANCELLED, statusLine = "Cancelled")
            }
        } catch (e: Exception) {
            val currentState = _tasks.value.firstOrNull { it.id == task.id }?.state
            if (currentState != DownloadState.CANCELLED) {
                val msg = e.message.orEmpty()
                val friendly = when {
                    msg.contains("destroyed", ignoreCase = true) ||
                        msg.contains("canceled", ignoreCase = true) ||
                        msg.contains("cancelled", ignoreCase = true) -> {
                        updateTask(task.id) {
                            it.copy(state = DownloadState.CANCELLED, statusLine = "Cancelled")
                        }
                        return
                    }
                    msg.contains("DRM", ignoreCase = true) -> "DRM-protected video is not supported."
                    else -> msg.lineSequence().lastOrNull { it.isNotBlank() } ?: "Download failed."
                }
                updateTask(task.id) {
                    it.copy(
                        state = DownloadState.FAILED,
                        statusLine = "Failed",
                        errorMessage = friendly
                    )
                }
            }
        } finally {
            synchronized(activeProcessIds) {
                activeProcessIds.remove(task.id)
            }
            runCatching { jobDir.deleteRecursively() }
        }
    }

    fun cancelDownload(taskId: String) {
        updateTask(taskId) {
            if (it.isActive) {
                it.copy(state = DownloadState.CANCELLED, statusLine = "Cancelling...")
            } else {
                it
            }
        }
        val processId = synchronized(activeProcessIds) { activeProcessIds.remove(taskId) }
        if (processId != null) {
            scope.launch {
                runCatching { YoutubeDL.getInstance().destroyProcessById(processId) }
            }
        }
    }

    fun cancelAllActive() {
        _tasks.value.filter { it.isActive }.forEach { cancelDownload(it.id) }
    }

    fun dismissTask(taskId: String) {
        _tasks.update { list -> list.filterNot { it.id == taskId && !it.isActive } }
    }

    fun clearFinishedTasks() {
        _tasks.update { list -> list.filter { it.isActive } }
    }

    fun removeHistoryItem(item: SavedMediaItem, deleteFromStorage: Boolean) {
        if (deleteFromStorage) {
            MediaStorePublisher.deleteMedia(appContext, item.uriString)
        }
        _history.update { list -> list.filterNot { it.id == item.id } }
        prefs.saveHistory(_history.value)
    }

    suspend fun updateYtDlp(nightly: Boolean = false): Result<String> = withContext(Dispatchers.IO) {
        ensureInitialized().onFailure { return@withContext Result.failure(it) }
        runCatching {
            val channel = if (nightly) {
                YoutubeDL.UpdateChannel._NIGHTLY
            } else {
                YoutubeDL.UpdateChannel._STABLE
            }
            val status = YoutubeDL.getInstance().updateYoutubeDL(appContext, channel)
            val newVersion = YoutubeDL.getInstance().version(appContext) ?: "Unknown"
            _ytDlpVersion.value = newVersion
            when (status) {
                YoutubeDL.UpdateStatus.DONE -> "Updated yt-dlp to $newVersion"
                YoutubeDL.UpdateStatus.ALREADY_UP_TO_DATE -> "Already up to date ($newVersion)"
                else -> "Current version: $newVersion"
            }
        }
    }

    private fun findResultFile(dir: File): File? {
        val ignoredExtensions = setOf("part", "ytdl", "temp", "json", "vtt", "srt", "jpg", "webp", "png")
        return dir.listFiles()
            ?.filter { it.isFile && it.length() > 0L && it.extension.lowercase() !in ignoredExtensions }
            ?.maxByOrNull { it.length() }
            ?: dir.listFiles()?.filter { it.isFile && it.length() > 0L }?.maxByOrNull { it.length() }
    }

    private fun updateTask(taskId: String, transform: (DownloadTask) -> DownloadTask) {
        _tasks.update { list ->
            list.map { item -> if (item.id == taskId) transform(item) else item }
        }
    }

    companion object {
        @Volatile
        private var INSTANCE: DownloadRepository? = null

        fun getInstance(context: Context): DownloadRepository {
            return INSTANCE ?: synchronized(this) {
                INSTANCE ?: DownloadRepository(context.applicationContext).also { INSTANCE = it }
            }
        }
    }
}
