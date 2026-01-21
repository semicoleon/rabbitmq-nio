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
import Logging

public final class AMQPFrameEncoder: MessageToByteEncoder {
    public init(logger: Logger) {
        self.logger = logger
    }
    
    public typealias OutboundIn = AMQPOutbound

    let logger: Logger

    public func encode(data: AMQPOutbound, out: inout ByteBuffer) throws {
        logger.trace("AMQPFrameEncoder.encode: \(data)", metadata: {
            if let channelId = data.channelId {
                return ["channelId": .stringConvertible(channelId)]
            } else {
                return nil
            }
        }())

        switch data {
        case .frame(let frame): 
            try frame.encode(into: &out)
        case .bulk(let frames):
            for frame in frames {
                try frame.encode(into: &out)
            }
        case .bytes(let bytes):
            _ = out.writeBytes(bytes)
        }
    }
}
