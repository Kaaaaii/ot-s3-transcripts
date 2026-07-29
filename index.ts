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

// Listen for ticket deletion to process S3 upload independently
opendiscord.events.get("onTicketDelete").listen(async (ticket, user, channel, reason) => {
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



        // Determine S3 upload paths
        const userId = creator?.id || user.id
        // Extract numbers from channel name if available (e.g. ticket-4 -> 4) or fallback to channel ID
        const ticketNumberMatch = channel.name.match(/\d+/)
        const ticketIdOrNumber = ticketNumberMatch ? ticketNumberMatch[0] : channel.id
        const ticketFolderName = `ticket_${ticketIdOrNumber}`

        let basePath = pathPattern
            .replace("{user}", userId)
            .replace("{ticket}", ticketFolderName)

        if (!basePath.endsWith("/")) basePath += "/"

        // Download attachments and upload to assets/ directory (Max 50MB total limit)
        const MAX_TOTAL_BYTES = 50 * 1024 * 1024 // 50MB
        let totalUploadedBytes = 0
        let attachmentsSaved = 0
        let attachmentsSkipped = 0

        const processedMessages = await Promise.all(transcriptMessages.map(async (m: any) => {
            const rawMsg = m.message || m.rawMessage || m
            const rawAttachments = rawMsg.attachments ? Array.from(rawMsg.attachments.values()) : (m.files || [])
            const updatedAttachments: any[] = []

            for (const att of rawAttachments) {
                const attUrl = att.url || att.proxyURL
                const attName = att.name || att.filename || "file"
                const attSize = att.size || 0

                if (attUrl && totalUploadedBytes + attSize <= MAX_TOTAL_BYTES) {
                    try {
                        const res = await fetch(attUrl)
                        if (res.ok) {
                            const arrayBuffer = await res.arrayBuffer()
                            const buffer = Buffer.from(arrayBuffer)
                            const assetKey = `${basePath}assets/${attName}`

                            await s3Client.send(new PutObjectCommand({
                                Bucket: bucket,
                                Key: assetKey,
                                Body: buffer,
                                ContentType: res.headers.get("content-type") || "application/octet-stream"
                            }))

                            totalUploadedBytes += buffer.length
                            attachmentsSaved++
                            updatedAttachments.push({
                                ...att,
                                url: `./assets/${attName}`,
                                proxyURL: `./assets/${attName}`
                            })
                            continue
                        }
                    } catch (e) {
                        opendiscord.log(`S3 Transcripts Plugin: Failed to download/upload attachment ${attName}`, "warning")
                    }
                }

                if (attUrl && attSize > 0 && totalUploadedBytes + attSize > MAX_TOTAL_BYTES) {
                    attachmentsSkipped++
                }
                updatedAttachments.push(att)
            }

            return {
                ...m,
                files: updatedAttachments,
                rawMessage: {
                    ...rawMsg,
                    attachments: updatedAttachments
                }
            }
        }))

        // Render HTML transcript with updated attachment links and header stats
        const htmlContent = renderFallbackHtml(infoJson, processedMessages, attachmentsSaved, attachmentsSkipped)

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
            Body: JSON.stringify({ ...infoJson, messages: processedMessages }, null, 2),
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

function renderFallbackHtml(info: any, messagesOverride?: any[], attachmentsSaved: number = 0, attachmentsSkipped: number = 0): string {
    const fs = require("fs")
    const path = require("path")

    let bundleJs = ""
    try {
        const bundlePath = path.join(__dirname, "transcript.bundle.min.obv.js")
        if (fs.existsSync(bundlePath)) {
            bundleJs = fs.readFileSync(bundlePath, "utf8")
        }
    } catch (e) {}

    const ticketName = info.ticket.name || "Ticket Transcript"
    const guildName = info.ticket.guild.name || "Discord Server"
    const messages = messagesOverride || info.messages || []

    const channelB64 = Buffer.from(JSON.stringify({ name: ticketName, id: info.ticket.id })).toString("base64")
    const serverB64 = Buffer.from(JSON.stringify({ name: guildName, id: info.ticket.guild.id })).toString("base64")

    const formattedMessages = messages.map((m: any) => {
        const rawMsg = m.message || m.rawMessage || m
        const authorId = rawMsg.author?.id || m.author?.id || "0"
        const authorUsername = rawMsg.author?.username || m.author?.username || "User"
        const authorNick = rawMsg.author?.displayName || rawMsg.member?.nickname || authorUsername
        const authorTag = rawMsg.author?.discriminator || "0"
        const authorAvatar = rawMsg.author?.avatar || m.author?.avatar || ""

        // Build discordData mapping for author metadata lookups in Ticket Tool bundle
        const discordData: Record<string, any> = {}
        if (authorId !== "0") {
            discordData[authorId] = {
                name: authorUsername,
                tag: authorTag,
                nick: authorNick,
                avatar: authorAvatar
            }
        }

        return {
            id: rawMsg.id || String(Date.now()),
            user_id: authorId,
            username: authorUsername,
            nick: authorNick,
            tag: authorTag,
            avatar: authorAvatar,
            bot: rawMsg.author?.bot ?? m.author?.bot ?? false,
            content: rawMsg.content ?? m.content ?? "",
            attachments: (rawMsg.attachments ? Array.from(rawMsg.attachments.values()) : m.files) || [],
            embeds: rawMsg.embeds || m.embeds || [],
            components: rawMsg.components || m.components || [],
            reactions: rawMsg.reactions || [],
            discordData: discordData,
            created: rawMsg.createdTimestamp || m.timestamp || Date.now(),
            edited: rawMsg.editedTimestamp || null
        }
    })
    const messagesB64 = Buffer.from(JSON.stringify(formattedMessages)).toString("base64")

    const scriptBlock = bundleJs
        ? `<script type="text/javascript">${bundleJs}</script>`
        : `<script src="https://tickettool.xyz/transcript/transcript.bundle.min.obv.js"></script>`

    return `<Server-Info>
    Server: ${guildName} (${info.ticket.guild.id})
    Channel: ${ticketName} (${info.ticket.id})
    Messages: ${messages.length}
    Attachments Saved: ${attachmentsSaved}
    Attachments Skipped: ${attachmentsSkipped}
    
<User-Info>

<Base-Transcript>
    ${scriptBlock}<script type="text/javascript">let channel = "${channelB64}";let server = "${serverB64}";let messages = "${messagesB64}";window.Convert(messages, channel, server)</script>`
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
