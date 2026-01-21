//===----------------------------------------------------------------------===//
//
// This source file is part of the RabbitMQNIO project
//
// Copyright (c) 2023 RabbitMQNIO project authors
// Licensed under Apache License v2.0
//
// See LICENSE.txt for license information
//
// SPDX-License-Identifier: Apache-2.0
//
//===----------------------------------------------------------------------===//

import NIOCore
import AMQPProtocol
import Logging

public final class AMQPFrameDecoder: ByteToMessageDecoder  {
    public init(logger: Logger) {
        self.logger = logger
    }
    
    public typealias InboundOut = Frame

    let logger: Logger

    public func decode(context: ChannelHandlerContext, buffer: inout ByteBuffer) throws -> DecodingState {
        do {
            // Don't update `buffer` until we're sure we've got all the data we need
            var copy = buffer

            let frame = try Frame.decode(from: &copy)
            logger.trace("AMQPFrameDecoder.decode: \(frame)", metadata: ["channelId": .stringConvertible(frame.channelID)])
            context.fireChannelRead(wrapInboundOut(frame))

            // Decoding succeeded, we can update `buffer` with the position we read to now.
            buffer = copy
            return .continue
        } catch let error {
            guard let error = error as? ProtocolError, case .incomplete = error else {
                logger.error("Error during frame decoding: \(error)")
                throw error
            }

            return .needMoreData
        }
    }

    public func decodeLast(context: ChannelHandlerContext, buffer: inout ByteBuffer, seenEOF: Bool) throws -> DecodingState  {
        return .needMoreData
    }
}
