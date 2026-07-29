import { api, opendiscord, utilities } from "#opendiscord"
import { S3Client, PutObjectCommand } from "@aws-sdk/client-s3"

if (opendiscord.project !== "openticket") {
    throw new api.ODPluginError("This plugin only works in Open Ticket.")
}

declare module "#opendiscord-types" {
    export interface ODPluginManagerIdMappings {
        "s3-transcripts": api.ODPlugin
    }
    export interface ODConfigManagerIdMappings {
        "s3-transcripts:config": api.ODJsonConfig<{
            enabled: boolean,
            region: string,
            endpoint: string,
            bucket: string,
            accessKeyId: string,
            secretAccessKey: string,
            forcePathStyle: boolean,
            pathPattern: string
        }>
    }
}

// Register plugin config
opendiscord.events.get("onConfigLoad").listen((configs) => {
    configs.add(new api.ODJsonConfig("s3-transcripts:config", "config.json", "./plugins/s3-transcripts/"))
})

// Listen for transcript creation completion
opendiscord.events.get("onTranscriptReady").listen(async (transcripts, ticket, channel, user) => {
    try {
        const configManager = opendiscord.configs.get("s3-transcripts:config")
        const cfg = configManager.data

        const isEnabled = process.env.S3_ENABLED !== undefined ? process.env.S3_ENABLED === "true" : cfg.enabled
        if (!isEnabled) return

        const bucket = process.env.S3_BUCKET || cfg.bucket
        if (!bucket) {
            opendiscord.log("S3 Transcripts Plugin: S3 Bucket is not specified! Skipping S3 upload.", "warning")
            return
        }

        const region = process.env.S3_REGION || cfg.region || "us-east-1"
        const endpoint = process.env.S3_ENDPOINT || cfg.endpoint || undefined
        const accessKeyId = process.env.S3_ACCESS_KEY_ID || process.env.AWS_ACCESS_KEY_ID || cfg.accessKeyId
        const secretAccessKey = process.env.S3_SECRET_ACCESS_KEY || process.env.AWS_SECRET_ACCESS_KEY || cfg.secretAccessKey
        const forcePathStyle = process.env.S3_FORCE_PATH_STYLE !== undefined
            ? process.env.S3_FORCE_PATH_STYLE === "true"
            : cfg.forcePathStyle
        const pathPattern = process.env.S3_PATH_PATTERN || cfg.pathPattern || "transcripts/{user}/{ticket}/"

        // Initialize AWS S3 Client
        const s3Client = new S3Client({
            region,
            endpoint: endpoint ? (endpoint.startsWith("http") ? endpoint : `https://${endpoint}`) : undefined,
            credentials: (accessKeyId && secretAccessKey) ? {
                accessKeyId,
                secretAccessKey
            } : undefined,
            forcePathStyle
        })

        // Fetch ticket metadata
        const creator = await opendiscord.tickets.getTicketUser(ticket, "creator")
        const closer = await opendiscord.tickets.getTicketUser(ticket, "closer")
        const claimer = await opendiscord.tickets.getTicketUser(ticket, "claimer")
        const pinner = await opendiscord.tickets.getTicketUser(ticket, "pinner")

        const rawMessages = await opendiscord.transcripts.collector.collectAllMessages(ticket)
        const transcriptMessages = rawMessages ? await opendiscord.transcripts.collector.convertMessagesToTranscriptData(rawMessages) : []

        const historyDb = opendiscord.databases.get("opendiscord:transcripts")
        const historyRecord = historyDb ? await historyDb.get("opendiscord:transcript", "C:" + channel.id + ",U:" + user.id) : null

        // Build info JSON
        const infoJson = {
            ticket: {
                id: channel.id,
                name: channel.name,
                guild: {
                    id: channel.guild.id,
                    name: channel.guild.name
                },
                creator: creator ? {
                    id: creator.id,
                    username: creator.username,
                    displayName: creator.displayName,
                    avatar: creator.displayAvatarURL()
                } : null,
                closer: closer ? {
                    id: closer.id,
                    username: closer.username,
                    displayName: closer.displayName,
                    avatar: closer.displayAvatarURL()
                } : null,
                claimer: claimer ? {
                    id: claimer.id,
                    username: claimer.username,
                    displayName: claimer.displayName,
                    avatar: claimer.displayAvatarURL()
                } : null,
                pinner: pinner ? {
                    id: pinner.id,
                    username: pinner.username,
                    displayName: pinner.displayName,
                    avatar: pinner.displayAvatarURL()
                } : null,
                deleter: {
                    id: user.id,
                    username: user.username,
                    displayName: user.displayName,
                    avatar: user.displayAvatarURL()
                },
                openedOn: ticket.get("opendiscord:opened-on").value ?? null,
                closedOn: ticket.get("opendiscord:closed-on").value ?? null,
                claimedOn: ticket.get("opendiscord:claimed-on").value ?? null,
                pinnedOn: ticket.get("opendiscord:pinned-on").value ?? null,
                deletedOn: Date.now()
            },
            messageCount: transcriptMessages.length,
            messages: transcriptMessages
        }

        // Obtain HTML transcript
        let htmlContent: string | null = null
        if (historyRecord && historyRecord.transcriptUrl) {
            try {
                const response = await fetch(historyRecord.transcriptUrl)
                if (response.ok) {
                    htmlContent = await response.text()
                }
            } catch (e) {
                opendiscord.log("S3 Transcripts Plugin: Failed to fetch remote HTML transcript, generating fallback.", "warning")
            }
        }

        if (!htmlContent) {
            // Generate fallback HTML string if remote URL was not available
            htmlContent = renderFallbackHtml(infoJson)
        }

        // Determine S3 upload paths
        const userFolderName = (creator?.username || creator?.displayName || user.username || user.displayName || user.id).toLowerCase().replace(/[^a-z0-9_-]/g, "_")
        const ticketFolderName = channel.name.toLowerCase().replace(/[^a-z0-9_-]/g, "_")

        let basePath = pathPattern
            .replace("{user}", userFolderName)
            .replace("{ticket}", ticketFolderName)

        if (!basePath.endsWith("/")) basePath += "/"

        const htmlKey = `${basePath}transcript.html`
        const jsonKey = `${basePath}transcript.json`

        // Upload transcript.html
        await s3Client.send(new PutObjectCommand({
            Bucket: bucket,
            Key: htmlKey,
            Body: htmlContent,
            ContentType: "text/html; charset=utf-8"
        }))

        // Upload transcript.json
        await s3Client.send(new PutObjectCommand({
            Bucket: bucket,
            Key: jsonKey,
            Body: JSON.stringify(infoJson, null, 2),
            ContentType: "application/json; charset=utf-8"
        }))

        opendiscord.log(`Successfully uploaded transcript to S3 at ${basePath}`, "plugin", [
            { key: "bucket", value: bucket },
            { key: "htmlKey", value: htmlKey },
            { key: "jsonKey", value: jsonKey }
        ])
    } catch (err: any) {
        opendiscord.log(`Failed to upload transcript to S3: ${err?.message || err}`, "error")
    }
})

function renderFallbackHtml(info: any): string {
    const ticketName = info.ticket.name || "Ticket Transcript"
    const guildName = info.ticket.guild.name || "Discord Server"
    const messages = info.messages || []

    const messageItemsHtml = messages.map((m: any) => {
        const authorName = m.author?.displayname || m.author?.username || "User"
        const authorPfp = m.author?.pfp || "https://cdn.discordapp.com/embed/avatars/0.png"
        const content = m.content || ""
        const timestamp = m.timestamp ? new Date(m.timestamp).toLocaleString() : ""

        let attachmentsHtml = ""
        if (m.files && Array.isArray(m.files)) {
            attachmentsHtml = m.files.map((f: any) => `<div class="attachment"><a href="${f.url}" target="_blank">📎 ${f.name} (${f.size} ${f.unit})</a></div>`).join("")
        }

        return `
            <div class="message">
                <img class="avatar" src="${authorPfp}" alt="${authorName}" />
                <div class="message-body">
                    <div class="header">
                        <span class="author">${escapeHtml(authorName)}</span>
                        <span class="timestamp">${escapeHtml(timestamp)}</span>
                    </div>
                    <div class="content">${escapeHtml(content)}</div>
                    ${attachmentsHtml}
                </div>
            </div>
        `
    }).join("\n")

    return `<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>${escapeHtml(ticketName)} - ${escapeHtml(guildName)}</title>
    <style>
        body { background-color: #313338; color: #dbdee1; font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; margin: 0; padding: 20px; }
        .container { max-width: 900px; margin: 0 auto; background: #2b2d31; border-radius: 8px; overflow: hidden; box-shadow: 0 4px 15px rgba(0,0,0,0.3); }
        .top-header { background: #1e1f22; padding: 20px; border-bottom: 2px solid #5865f2; }
        .top-header h1 { margin: 0 0 5px 0; color: #ffffff; font-size: 24px; }
        .top-header p { margin: 0; color: #949ba4; font-size: 14px; }
        .messages { padding: 20px; }
        .message { display: flex; margin-bottom: 16px; }
        .avatar { width: 40px; height: 40px; border-radius: 50%; margin-right: 16px; }
        .message-body { flex: 1; }
        .header { margin-bottom: 4px; }
        .author { font-weight: bold; color: #f2f3f5; margin-right: 8px; }
        .timestamp { font-size: 12px; color: #949ba4; }
        .content { color: #dbdee1; white-space: pre-wrap; word-break: break-word; line-height: 1.4; }
        .attachment { margin-top: 6px; font-size: 13px; }
        .attachment a { color: #00a8fc; text-decoration: none; }
        .attachment a:hover { text-decoration: underline; }
    </style>
</head>
<body>
    <div class="container">
        <div class="top-header">
            <h1>${escapeHtml(ticketName)}</h1>
            <p>Server: ${escapeHtml(guildName)} | Messages: ${messages.length}</p>
        </div>
        <div class="messages">
            ${messageItemsHtml}
        </div>
    </div>
</body>
</html>`
}

function escapeHtml(str: string): string {
    if (!str) return ""
    return String(str)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#039;")
}
