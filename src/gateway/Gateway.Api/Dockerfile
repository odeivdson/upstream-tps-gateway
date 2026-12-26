FROM mcr.microsoft.com/dotnet/sdk:10.0@sha256:20ea3ff66cb468380b277c332b64cf816a385e44179a11f43fbd9385de4b0f60 AS build
WORKDIR /src
COPY Gateway.Domain/Gateway.Domain.csproj Gateway.Domain/
COPY Gateway.Application/Gateway.Application.csproj Gateway.Application/
COPY Gateway.Infrastructure/Gateway.Infrastructure.csproj Gateway.Infrastructure/
COPY Gateway.Api/Gateway.Api.csproj Gateway.Api/
RUN dotnet restore Gateway.Api/Gateway.Api.csproj

COPY . .
RUN dotnet publish Gateway.Api/Gateway.Api.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0-noble-chiseled@sha256:b0d2fb5222beaf8dd6501192a8cafbef42a04fcfcc72602ecd4c4e756aacc2fb AS runtime
WORKDIR /app
COPY --from=build /app/publish .
USER $APP_UID
EXPOSE 8080 9090
ENTRYPOINT ["dotnet", "Gateway.Api.dll"]
