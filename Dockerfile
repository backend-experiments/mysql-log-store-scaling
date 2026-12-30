FROM scratch
COPY build/load /load
ENTRYPOINT ["/load"]
