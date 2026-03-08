using System;

namespace Basis.Network.Core.Compression
{
    /// <summary>
    /// XOR-based chunk delta compression for avatar byte payloads.
    /// Divides the payload into 8-byte chunks, emits a uint32 bitmask indicating
    /// which chunks changed, followed by only the XOR'd bytes of changed chunks.
    /// Includes a baseline sequence byte so clients can detect mismatched baselines.
    /// </summary>
    public static class AvatarDeltaCompression
    {
        public const int ChunkSize = 8;
        public const int BitmaskSize = 4; // uint32
        public const int SeqSize = 1;     // baseline sequence byte

        /// <summary>
        /// Encodes delta between current and baseline into deltaBuffer.
        /// Format: [baselineSeq:1][bitmask:4][changed_chunk_0:8][changed_chunk_1:8]...
        /// Returns total bytes written.
        /// </summary>
        public static int EncodeDelta(byte[] current, byte[] baseline, byte[] deltaBuffer, byte baselineSeq)
        {
            int payloadLen = current.Length;
            int numChunks = (payloadLen + ChunkSize - 1) / ChunkSize;

            // Write baseline sequence byte first
            deltaBuffer[0] = baselineSeq;

            uint bitmask = 0;
            int writePos = SeqSize + BitmaskSize; // skip seq + bitmask header

            for (int chunk = 0; chunk < numChunks; chunk++)
            {
                int start = chunk * ChunkSize;
                int end = Math.Min(start + ChunkSize, payloadLen);

                bool changed = false;
                for (int i = start; i < end; i++)
                {
                    if (current[i] != baseline[i])
                    {
                        changed = true;
                        break;
                    }
                }

                if (changed)
                {
                    bitmask |= (1u << chunk);
                    for (int b = 0; b < ChunkSize; b++)
                    {
                        int i = start + b;
                        deltaBuffer[writePos++] = (i < payloadLen)
                            ? (byte)(current[i] ^ baseline[i])
                            : (byte)0; // pad partial last chunk
                    }
                }
            }

            // Write bitmask little-endian after seq byte
            deltaBuffer[SeqSize + 0] = (byte)(bitmask);
            deltaBuffer[SeqSize + 1] = (byte)(bitmask >> 8);
            deltaBuffer[SeqSize + 2] = (byte)(bitmask >> 16);
            deltaBuffer[SeqSize + 3] = (byte)(bitmask >> 24);

            return writePos;
        }

        /// <summary>
        /// Legacy overload without baseline sequence (for tests / backwards compat).
        /// Uses seq=0.
        /// </summary>
        public static int EncodeDelta(byte[] current, byte[] baseline, byte[] deltaBuffer)
        {
            return EncodeDelta(current, baseline, deltaBuffer, 0);
        }

        /// <summary>
        /// Maximum encoded delta size for a given payload length.
        /// </summary>
        public static int MaxDeltaSize(int payloadLength)
        {
            int numChunks = (payloadLength + ChunkSize - 1) / ChunkSize;
            return SeqSize + BitmaskSize + numChunks * ChunkSize;
        }

        /// <summary>
        /// Decodes a delta from raw bytes, XOR'ing with baseline into output.
        /// deltaData starts at deltaOffset: [baselineSeq:1][bitmask:4][changed_chunks...]
        /// output must be at least baseline.Length.
        /// Returns the baselineSeq byte so callers can validate it.
        /// </summary>
        public static byte DecodeDelta(byte[] deltaData, int deltaOffset, byte[] baseline, byte[] output)
        {
            int payloadLen = baseline.Length;
            Buffer.BlockCopy(baseline, 0, output, 0, payloadLen);

            byte seq = deltaData[deltaOffset];

            uint bitmask = (uint)deltaData[deltaOffset + SeqSize]
                         | ((uint)deltaData[deltaOffset + SeqSize + 1] << 8)
                         | ((uint)deltaData[deltaOffset + SeqSize + 2] << 16)
                         | ((uint)deltaData[deltaOffset + SeqSize + 3] << 24);

            int readPos = deltaOffset + SeqSize + BitmaskSize;

            for (int chunk = 0; chunk < 32 && bitmask != 0; chunk++)
            {
                if ((bitmask & (1u << chunk)) == 0)
                    continue;

                int start = chunk * ChunkSize;
                for (int b = 0; b < ChunkSize; b++)
                {
                    if (readPos >= deltaData.Length)
                        return seq; // guard against truncated data
                    byte xorByte = deltaData[readPos++];
                    int i = start + b;
                    if (i < payloadLen)
                        output[i] = (byte)(baseline[i] ^ xorByte);
                }
            }

            return seq;
        }

        /// <summary>
        /// Decodes a delta directly from a NetDataReader.
        /// Reads: [baselineSeq:1][bitmask:4][changed_chunks:N*8]
        /// Applies XOR to baseline, writes result into output.
        /// Returns the baselineSeq byte so callers can validate it.
        /// </summary>
        public static byte DecodeDelta(NetDataReader reader, byte[] baseline, byte[] output)
        {
            int payloadLen = baseline.Length;
            Buffer.BlockCopy(baseline, 0, output, 0, payloadLen);

            byte seq = reader.GetByte();
            uint bitmask = reader.GetUInt();

            for (int chunk = 0; chunk < 32 && bitmask != 0; chunk++)
            {
                if ((bitmask & (1u << chunk)) == 0)
                    continue;

                int start = chunk * ChunkSize;
                for (int b = 0; b < ChunkSize; b++)
                {
                    if (reader.AvailableBytes <= 0)
                        return seq; // guard against truncated data
                    byte xorByte = reader.GetByte();
                    int i = start + b;
                    if (i < payloadLen)
                        output[i] = (byte)(baseline[i] ^ xorByte);
                }
            }

            return seq;
        }
    }
}
