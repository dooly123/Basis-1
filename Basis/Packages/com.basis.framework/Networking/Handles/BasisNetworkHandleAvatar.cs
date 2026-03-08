using Basis.Network.Core;
using Basis.Network.Core.Compression;
using Basis.Scripts.Networking;
using Basis.Scripts.Networking.NetworkedAvatar;
using Basis.Scripts.Networking.Receivers;
using Basis.Scripts.Profiler;
using System;
using System.Collections.Concurrent;
using static Basis.Network.Core.Compression.BasisAvatarBitPacking;
using static Basis.Network.Core.Compression.AvatarDeltaCompression;
using static SerializableBasis;
public static class BasisNetworkHandleAvatar
{
    public static ConcurrentQueue<ServerSideSyncPlayerMessage> Message = new ConcurrentQueue<ServerSideSyncPlayerMessage>();

    // Baseline per player (payload bytes only). Size depends on DataQualityLevel.
    private static readonly ConcurrentDictionary<ushort, byte[]> AvatarBaselines = new ConcurrentDictionary<ushort, byte[]>();

    // Track which quality the baseline was built for (so we can decide whether to refresh).
    private static readonly ConcurrentDictionary<ushort, byte> BaselineQuality = new ConcurrentDictionary<ushort, byte>();

    // Track baseline sequence number per player for delta validation.
    private static readonly ConcurrentDictionary<ushort, byte> BaselineSequence = new ConcurrentDictionary<ushort, byte>();

    public static void HandleAvatarUpdate(NetPacketReader reader, DeliveryMethod deliveryMethod)
    {
        HandleFullAvatarUpdate(reader);
    }

    private static void HandleFullAvatarUpdate(NetPacketReader reader)
    {
        BasisNetworkProfiler.AddToCounter(BasisNetworkProfilerCounter.ServerSideSyncPlayer, reader.AvailableBytes);

        if (!Message.TryDequeue(out ServerSideSyncPlayerMessage ssm))
            ssm = new ServerSideSyncPlayerMessage();

        // Read header manually to extract baselineSeq before the rest
        ushort playerId = reader.GetUShort();
        byte interval = reader.GetByte();
        byte qualityByte = reader.GetByte();
        byte baselineSeq = reader.GetByte();

        var quality = (BitQuality)qualityByte;

        ssm.playerIdMessage.playerID = playerId;
        ssm.interval = interval;

        if (!BasisAvatarBitPacking.IsValidQuality(quality))
        {
            BasisDebug.LogError($"Invalid quality in keyframe: {qualityByte}", BasisDebug.LogTag.Networking);
            return;
        }

        int expectedSize = BasisAvatarBitPacking.ConvertToSize(quality);

        if (reader.AvailableBytes < expectedSize)
        {
            BasisDebug.LogError($"Keyframe payload too small. Need {expectedSize}, have {reader.AvailableBytes}", BasisDebug.LogTag.Networking);
            return;
        }

        // Read payload
        if (ssm.avatarSerialization.array == null || ssm.avatarSerialization.array.Length != expectedSize)
            ssm.avatarSerialization.array = new byte[expectedSize];

        reader.GetBytes(ssm.avatarSerialization.array, expectedSize);
        ssm.avatarSerialization.DataQualityLevel = qualityByte;

        // Read additional data
        if (reader.TryGetByte(out byte additionalCount))
        {
            ssm.avatarSerialization.AdditionalAvatarDataSize = additionalCount;
            if (additionalCount > 0 && additionalCount <= 256)
            {
                ssm.avatarSerialization.LinkedAvatarIndex = reader.GetByte();
                ssm.avatarSerialization.AdditionalAvatarDatas = new AdditionalAvatarData[additionalCount];
                for (int i = 0; i < additionalCount; i++)
                {
                    ssm.avatarSerialization.AdditionalAvatarDatas[i] = new AdditionalAvatarData();
                    ssm.avatarSerialization.AdditionalAvatarDatas[i].Deserialize(reader);
                }
            }
            else
            {
                ssm.avatarSerialization.AdditionalAvatarDatas = null;
            }
        }

        // Update baseline from keyframe — this is the synchronization anchor
        byte[] baseline;
        if (!AvatarBaselines.TryGetValue(playerId, out baseline) || baseline == null || baseline.Length != expectedSize)
        {
            baseline = new byte[expectedSize];
            AvatarBaselines[playerId] = baseline;
        }
        Buffer.BlockCopy(ssm.avatarSerialization.array, 0, baseline, 0, expectedSize);
        BaselineQuality[playerId] = qualityByte;
        BaselineSequence[playerId] = baselineSeq;

        if (BasisNetworkPlayers.RemotePlayers.TryGetValue(playerId, out BasisNetworkReceiver player))
        {
            BasisNetworkAvatarDecompressor.DecompressAndProcessAvatar(player, ssm);
        }

        Message.Enqueue(ssm);
        TrimQueue();
    }

    private static void TrimQueue()
    {
        if (Message.Count > 256)
        {
            while (Message.TryDequeue(out _)) { }
            BasisDebug.LogError("Messages Exceeded 250! Resetting");
        }
    }

    /// <summary>
    /// Handles a delta-compressed avatar update on DeltaPlayerAvatarChannel.
    /// Wire format: [PlayerID:2][interval:1][quality:1][baselineSeq:1][bitmask:4][changed_chunks:N*8][additionalSize:1][additional...]
    /// </summary>
    public static void HandleDeltaAvatarUpdate(NetPacketReader reader)
    {
        BasisNetworkProfiler.AddToCounter(BasisNetworkProfilerCounter.ServerSideSyncPlayer, reader.AvailableBytes);

        // Read header: playerID + interval (same layout as keyframe)
        ushort playerId = reader.GetUShort();
        byte interval = reader.GetByte();

        // Read quality byte
        byte qualityByte = reader.GetByte();
        var quality = (BitQuality)qualityByte;

        if (!BasisAvatarBitPacking.IsValidQuality(quality))
        {
            // Unknown quality, skip
            return;
        }

        // Must have a baseline to apply delta against
        if (!AvatarBaselines.TryGetValue(playerId, out byte[] baseline) || baseline == null)
        {
            // No baseline yet — skip delta, wait for next keyframe
            return;
        }

        if (!BaselineQuality.TryGetValue(playerId, out byte baselineQ) || baselineQ != qualityByte)
        {
            // Quality mismatch — skip delta, wait for matching keyframe
            return;
        }

        int expectedSize = BasisAvatarBitPacking.ConvertToSize(quality);
        if (baseline.Length != expectedSize)
        {
            return;
        }

        // Decode XOR delta directly from reader into reconstructed payload
        // DecodeDelta now reads baselineSeq first and returns it for validation
        byte[] reconstructed = new byte[expectedSize];
        byte deltaSeq = AvatarDeltaCompression.DecodeDelta(reader, baseline, reconstructed);

        // Validate baseline sequence — if mismatched, the delta was computed against
        // a different baseline than what we have, so the result would be garbage
        if (BaselineSequence.TryGetValue(playerId, out byte expectedSeq) && deltaSeq != expectedSeq)
        {
            // Baseline sequence mismatch — discard this delta and clear baseline
            // to force keyframe receipt on next update
            AvatarBaselines.TryRemove(playerId, out _);
            BaselineQuality.TryRemove(playerId, out _);
            BaselineSequence.TryRemove(playerId, out _);
            return;
        }

        // Validate reconstructed position bytes for NaN/Inf (first 12 bytes = 3 floats)
        if (expectedSize >= 12 && !ValidatePositionBytes(reconstructed))
        {
            // Corrupted data detected — clear baseline to force fresh keyframe
            AvatarBaselines.TryRemove(playerId, out _);
            BaselineQuality.TryRemove(playerId, out _);
            BaselineSequence.TryRemove(playerId, out _);
            BasisDebug.LogError($"Delta produced non-finite position for player {playerId}, forcing keyframe resync", BasisDebug.LogTag.Networking);
            return;
        }

        // Read additional avatar data (same format as keyframe)
        byte additionalCount = reader.GetByte();
        AdditionalAvatarData[] additionalDatas = null;
        byte linkedAvatarIndex = 0;
        if (additionalCount > 0 && additionalCount <= 256)
        {
            linkedAvatarIndex = reader.GetByte();
            additionalDatas = new AdditionalAvatarData[additionalCount];
            for (int i = 0; i < additionalCount; i++)
            {
                additionalDatas[i] = new AdditionalAvatarData();
                additionalDatas[i].Deserialize(reader);
            }
        }

        // Build a full ServerSideSyncPlayerMessage and feed it through the normal path
        if (!Message.TryDequeue(out ServerSideSyncPlayerMessage ssm))
            ssm = new ServerSideSyncPlayerMessage();

        ssm.playerIdMessage.playerID = playerId;
        ssm.interval = interval;
        ssm.avatarSerialization.DataQualityLevel = qualityByte;
        ssm.avatarSerialization.array = reconstructed;
        ssm.avatarSerialization.AdditionalAvatarDataSize = additionalCount;
        ssm.avatarSerialization.AdditionalAvatarDatas = additionalDatas;
        ssm.avatarSerialization.LinkedAvatarIndex = linkedAvatarIndex;

        if (BasisNetworkPlayers.RemotePlayers.TryGetValue(playerId, out BasisNetworkReceiver player))
        {
            BasisNetworkAvatarDecompressor.DecompressAndProcessAvatar(player, ssm);
        }

        Message.Enqueue(ssm);
        TrimQueue();
    }

    /// <summary>
    /// Validates that the first 12 bytes (3 floats for position) don't contain NaN or Infinity.
    /// </summary>
    private static bool ValidatePositionBytes(byte[] data)
    {
        for (int i = 0; i < 3; i++)
        {
            float val = BitConverter.ToSingle(data, i * 4);
            if (float.IsNaN(val) || float.IsInfinity(val))
                return false;
        }
        return true;
    }

    public static void HandleAvatarChangeMessage(NetPacketReader reader)
    {
        ServerAvatarChangeMessage msg = new ServerAvatarChangeMessage();
        msg.Deserialize(reader);

        ushort playerId = msg.uShortPlayerId.playerID;
        if (BasisNetworkPlayers.Players.TryGetValue(playerId, out BasisNetworkPlayer player))
        {
            ((BasisNetworkReceiver)player).ReceiveAvatarChangeRequest(msg);
        }
        else
        {
            BasisDebug.Log("Missing Player For Message " + playerId);
        }
    }

    // Optional accessors if other systems need the baseline
    public static bool TryGetBaseline(ushort playerId, out byte[] baseline, out BitQuality quality)
    {
        baseline = null;
        quality = BitQuality.Medium;

        if (!AvatarBaselines.TryGetValue(playerId, out baseline))
            return false;

        if (!BaselineQuality.TryGetValue(playerId, out byte q))
            return true;

        quality = (BitQuality)q;
        return true;
    }
}
