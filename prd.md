 方案 B：另起一个 Go 项目自己实现一个最小 receiver                                                                                                                             
                                                                  
  如果不想依赖 pkg/libgse（比如要拆出去做成独立工具），照着 mockagent 抄一份就行。最小骨架：                                                                                    
   
  package main                                                                                                                                                                  
                                                                  
  import (
      "encoding/binary"
      "fmt"
      "io"
      "net"                                                                                                                                                                     
  )
                                                                                                                                                                                
  func main() {                                                   
      ln, _ := net.Listen("unix", "/tmp/ipc.state.report")
      for {
          conn, _ := ln.Accept()
          go handle(conn)
      }
  }

  func handle(conn net.Conn) {                                                                                                                                                  
      defer conn.Close()
      for {                                                                                                                                                                     
          head := make([]byte, 24)                                
          if _, err := io.ReadFull(conn, head); err != nil { return }
          msgType := binary.BigEndian.Uint32(head[:4])
          bodyLen := binary.BigEndian.Uint32(head[12:16])
          body := make([]byte, bodyLen)                                                                                                                                         
          if bodyLen > 0 {
              io.ReadFull(conn, body)                                                                                                                                           
          }                                                       
          fmt.Printf("type=%d body=%s\n", msgType, string(body))
          if msgType == 10 {
              // agent info 请求：返回给 collector 它要拿的 bizid/cloudid/ip                                                                                                    
              conn.Write([]byte(`{"bizid":1,"cloudid":0,"ip":"127.0.0.1","hostname":"mock","bk_agent_id":"...","bk_host_id":0}`))
          }                                                                                                                                                                     
      }                                                           
  }                                                                                                                                                                             
                                                                  
  ▎ 注意：collector 的 ReportCommonData 在收到 bizid 等字段后还会做 attach info，缺字段会报 agent info is empty。你返回的 JSON key 至少要有 bizid, cloudid, ip, hostname,       
  ▎ bk_agent_id, bk_host_id（gse.go:339-351 里用到的字段）。
                                                                                                                                                                                
  关键提醒                                                        

  - collector 启动时会先发一个 msgtype=10 拿 agent info（gse/gse.go:135-148），如果你 mock 端没响应正确字段，整个链路会卡在"等 agent info"超时。                                
  - bkmonitor-datalink/pkg/collector/example/example.yml 里大概率有现成的 gse host/net 配置可以参考，你照着把 host 改成你的 mock 路径就行。
                                                                                                                                                                                
  要不要我直接帮你写一个完整可跑的独立 mock receiver 项目骨架？        
