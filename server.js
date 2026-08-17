import express from "express";
import fetch from "node-fetch";
import cors from "cors";

const app = express();

app.use(cors());
app.use(express.json());

app.post("/api/spark", async(req, res) => {
    try {
        const requestBody = {
            model: "lite",
            messages: req.body.messages || [],
            stream: true,
        };

        const response = await fetch(
            "https://spark-api-open.xf-yun.com/v1/chat/completions", {
                method: "POST",
                headers: {
                    "Authorization": `Bearer ${process.env.SPARK_API_KEY}`,
                    "Content-Type": "application/json",
                },
                body: JSON.stringify(requestBody),
            }
        );

        if (!response.ok) {
            const errorText = await response.text();

            console.error("Spark API 错误:", errorText);

            return res.status(response.status).send(errorText);
        }

        res.setHeader("Content-Type", "text/plain; charset=utf-8");
        res.setHeader("Cache-Control", "no-cache");
        res.setHeader("Connection", "keep-alive");

        let buffer = "";

        response.body.on("data", chunk => {
            buffer += chunk.toString();

            const lines = buffer.split("\n");

            buffer = lines.pop();

            for (let line of lines) {
                line = line.trim();

                if (!line || line === "data: [DONE]") {
                    continue;
                }

                if (line.startsWith("data:")) {
                    line = line.slice(5).trim();
                }

                try {
                    const json = JSON.parse(line);

                    const delta =
                        json.choices &&
                        json.choices[0] &&
                        json.choices[0].delta ?
                        json.choices[0].delta.content :
                        null;

                    if (delta) {
                        res.write(delta);
                    }
                } catch (e) {
                    console.warn("解析错误:", e);
                }
            }
        });

        response.body.on("end", () => {
            res.end();
        });

        response.body.on("error", err => {
            console.error("流式传输错误:", err);

            if (!res.headersSent) {
                res.status(500).send("流式传输出错");
            } else {
                res.end();
            }
        });

    } catch (err) {
        console.error("代理请求出错:", err);

        if (!res.headersSent) {
            res.status(500).send("代理请求出错");
        }
    }
});

const PORT = process.env.PORT || 3000;

app.listen(PORT, "0.0.0.0", () => {
    console.log(`✅ Spark Proxy running on port ${PORT}`);
});