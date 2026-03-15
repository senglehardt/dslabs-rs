# Notes on Lab2

## AMO Messages
```
pub struct AMOCommand {
    pub client: Address,
    pub seq_num: u64,
    pub command: KvCommand,
}

pub struct AMOResult {
    pub seq_num: u64,
    pub result: KvResult,
}
```

## Msg Struct
```
pub enum Msg {
    Ping(Ping),
    GetView(GetView),
    ViewReply(ViewReply),
    Request(Request),
    Reply(Reply),
    ForwardRequest(ForwardRequest),
    ForwardReply(ForwardReply),
    StateTransfer(StateTransfer),
    StateTransferAck(StateTransferAck),
}
```

### Ping
Containts view number

### GetView
This corresponds to a unit struct, a struct with no fields, used purely as a signal/trigger message with no payload needed.
It's used to send a request carrying no data, just intent known to the receiver.

### ViewReply
Containts a view:
```
pub struct View {
    pub view_num: u64,
    pub primary: Option<Address>,
    pub backup: Option<Address>,
}
```

### Request
AMOCommand

### Reply
AMOResult

### ForwardRequest
"Primary → backup: forwarded client request."

### ForwardReply
"Backup → primary: acknowledgement of forwarded request."

### StateTransfer
"Primary → new backup: full state transfer."

### StateTransferAck
"New backup → primary: acknowledgement of state transfer."

